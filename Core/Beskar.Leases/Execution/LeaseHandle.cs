using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Diagnostics;
using Beskar.Memory.Results;

namespace Beskar.Leases.Execution;

internal sealed class LeaseHandle : ILeaseHandle
{
   private static readonly CancellationToken CanceledToken = new(canceled: true);
   private static readonly TimeSpan MaxTimerDueTime = TimeSpan.FromMilliseconds(int.MaxValue);

   private readonly ILeaseStore _store;
   private readonly ILeaseNotificationBus _notificationBus;
   private readonly TimeProvider _timeProvider;
   private readonly bool _useMonotonicClock;
   private readonly TimeSpan _ttl;
   private readonly double _renewRatio;
   private readonly TimeSpan _safetyMargin;
   private readonly Action<LeaseEventKind, LeaseResource, LeaseMode, FencingToken, TimeSpan, LeaseErrorCode?> _emitEvent;
   private readonly SemaphoreSlim _opGate = new(1, 1);
   private readonly Lock _lostGate = new();
   private readonly Lock _deadlineGate = new();
   private readonly ITimer? _expiryTimer;
   private readonly CancellationTokenSource? _heartbeatCts;
   private readonly Task? _heartbeatTask;

   private CancellationTokenSource? _lostCts;
   private int _mode;
   private ulong _fencingTokenValue;
   private long _expiresAtUtcTicks;
   private long _localAnchorTicks;
   private long _localDurationTicks;
   private int _state;
   private int _serverConfirmedLost;
   private int _serverReleased;
   private int _fencingTokenUncertain;
   private int _disposed;

   public LeaseHandle(
      LeaseGrant grant,
      TimeSpan ttl,
      bool autoRenew,
      double renewRatio,
      TimeSpan safetyMargin,
      long acquireStartClockTicks,
      ILeaseStore store,
      ILeaseNotificationBus notificationBus,
      TimeProvider timeProvider,
      Action<LeaseEventKind, LeaseResource, LeaseMode, FencingToken, TimeSpan, LeaseErrorCode?> emitEvent)
   {
      Resource = grant.Resource;
      _mode = (int)grant.Mode;
      OwnerId = grant.OwnerId;
      LeaseId = grant.LeaseId;
      _fencingTokenValue = grant.FencingToken.Value;
      AcquiredAtUtc = grant.AcquiredAtUtc;
      _expiresAtUtcTicks = grant.ExpiresAtUtc.UtcTicks;

      _store = store;
      _notificationBus = notificationBus;
      _timeProvider = timeProvider;
      _useMonotonicClock = ReferenceEquals(timeProvider, TimeProvider.System);
      _ttl = ttl;
      _renewRatio = double.IsNaN(renewRatio) || double.IsInfinity(renewRatio)
         ? 0.45
         : Math.Clamp(renewRatio, 0.2, 0.75);
      _safetyMargin = safetyMargin > TimeSpan.Zero ? safetyMargin : TimeSpan.Zero;
      _emitEvent = emitEvent;

      var grantedDurationTicks = grant.ExpiresAtUtc > grant.AcquiredAtUtc
         ? (grant.ExpiresAtUtc - grant.AcquiredAtUtc).Ticks
         : 0L;

      _localAnchorTicks = acquireStartClockTicks;
      _localDurationTicks = grantedDurationTicks;

      var initialRemaining = ComputeRemainingTime();

      if (initialRemaining <= TimeSpan.Zero)
      {
         _state = 2;
      }
      else
      {
         _expiryTimer = _timeProvider.CreateTimer(
            static state => ((LeaseHandle)state!).OnExpiryTimerElapsed(),
            this,
            ClampTimerDelay(initialRemaining),
            Timeout.InfiniteTimeSpan);
      }

      if (autoRenew && _state == 0 && ttl >= TimeSpan.FromMilliseconds(80))
      {
         _heartbeatCts = new CancellationTokenSource();
         _heartbeatTask = RunHeartbeatLoopAsync(_heartbeatCts.Token);
      }
   }

   public LeaseResource Resource { get; }

   public LeaseMode Mode => (LeaseMode)Volatile.Read(ref _mode);

   public string OwnerId { get; }

   public string LeaseId { get; }

   public FencingToken FencingToken => new(Volatile.Read(ref _fencingTokenValue));

   public DateTimeOffset AcquiredAtUtc { get; }

   public DateTimeOffset ExpiresAtUtc => new(Interlocked.Read(ref _expiresAtUtcTicks), TimeSpan.Zero);

   public CancellationToken LostToken
   {
      get
      {
         lock (_lostGate)
         {
            if (Volatile.Read(ref _state) != 0 || Volatile.Read(ref _disposed) != 0)
            {
               return CanceledToken;
            }

            _lostCts ??= new CancellationTokenSource();
            return _lostCts.Token;
         }
      }
   }

   public bool IsLost
   {
      get
      {
         if (Volatile.Read(ref _state) != 0)
         {
            return true;
         }

         return RemainingTime <= TimeSpan.Zero;
      }
   }

   public TimeSpan RemainingTime
   {
      get
      {
         if (Volatile.Read(ref _state) != 0)
         {
            return TimeSpan.Zero;
         }

         return ComputeRemainingTime();
      }
   }

   public bool IsExpiringSoon(TimeSpan margin)
      => RemainingTime <= margin;

   internal static long CaptureLocalClockTicks(TimeProvider timeProvider)
      => ReferenceEquals(timeProvider, TimeProvider.System)
         ? timeProvider.GetTimestamp()
         : timeProvider.GetUtcNow().UtcTicks;

   public async ValueTask<VoidResult<LeaseError>> RenewAsync(TimeSpan? extension = null, CancellationToken ct = default)
   {
      var renewTtl = extension ?? _ttl;
      var ttlValidation = LeaseValidation.ValidateTtl(renewTtl);

      if (ttlValidation.Failed)
      {
         return ttlValidation;
      }

      if (Volatile.Read(ref _state) != 0)
      {
         return new(LeaseError.LeaseLost(Resource));
      }

      await _opGate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _state) != 0)
         {
            return new(LeaseError.LeaseLost(Resource));
         }

         var opStartClockTicks = CaptureLocalClockTicks(_timeProvider);
         var currentToken = FencingToken;
         var result = await _store.RenewAsync(Resource, LeaseId, currentToken, renewTtl, ct).ConfigureAwait(false);
         var kindName = Resource.Kind.ToFastString();

         if (result.Failed)
         {
            LeaseMetrics.RecordRenewal(kindName, succeeded: false);
            SignalLost(result.Error.Code, serverConfirmed: result.Error.Code == LeaseErrorCode.LeaseLost);
            return new(result.Error);
         }

         AdvanceExpiryMonotonically(result.Success.UtcTicks);
         AdvanceLocalDeadlineMonotonically(opStartClockTicks, renewTtl.Ticks);
         RescheduleExpiryTimer();
         LeaseMetrics.RecordRenewal(kindName, succeeded: true);
         _emitEvent(LeaseEventKind.Renewed, Resource, Mode, currentToken, TimeSpan.Zero, null);
         return new();
      }
      finally
      {
         _opGate.Release();
      }
   }

   public async ValueTask<Result<FencingToken, LeaseError>> UpgradeToWriteAsync(TimeSpan? ttl = null, CancellationToken ct = default)
   {
      var upgradeTtl = ttl ?? _ttl;
      var ttlValidation = LeaseValidation.ValidateTtl(upgradeTtl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      if (Volatile.Read(ref _state) != 0)
      {
         return new(LeaseError.LeaseLost(Resource));
      }

      await _opGate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _state) != 0)
         {
            return new(LeaseError.LeaseLost(Resource));
         }

         ct.ThrowIfCancellationRequested();

         var opStartClockTicks = CaptureLocalClockTicks(_timeProvider);
         Result<LeaseGrant, LeaseError> result;

         try
         {
            result = await _store.UpgradeAsync(Resource, LeaseId, FencingToken, upgradeTtl, ct).ConfigureAwait(false);
         }
         catch (OperationCanceledException)
         {
            Volatile.Write(ref _fencingTokenUncertain, 1);
            throw;
         }

         if (result.Failed)
         {
            if (result.Error.Code == LeaseErrorCode.LeaseLost)
            {
               SignalLost(LeaseErrorCode.LeaseLost, serverConfirmed: true);
            }
            else if (result.Error.Code == LeaseErrorCode.StoreUnavailable)
            {
               Volatile.Write(ref _fencingTokenUncertain, 1);
            }

            return new(result.Error);
         }

         var grant = result.Success;
         Volatile.Write(ref _mode, (int)LeaseMode.Exclusive);
         Volatile.Write(ref _fencingTokenValue, grant.FencingToken.Value);
         AdvanceExpiryMonotonically(grant.ExpiresAtUtc.UtcTicks);
         AdvanceLocalDeadlineMonotonically(opStartClockTicks, upgradeTtl.Ticks);
         RescheduleExpiryTimer();
         LeaseMetrics.RecordModeTransition(Resource.Kind.ToFastString(), upgraded: true);
         _emitEvent(LeaseEventKind.Upgraded, Resource, LeaseMode.Exclusive, grant.FencingToken, TimeSpan.Zero, null);
         return new(grant.FencingToken);
      }
      finally
      {
         _opGate.Release();
      }
   }

   public async ValueTask<Result<FencingToken, LeaseError>> DowngradeToReadAsync(TimeSpan? ttl = null, CancellationToken ct = default)
   {
      var downgradeTtl = ttl ?? _ttl;
      var ttlValidation = LeaseValidation.ValidateTtl(downgradeTtl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      if (Volatile.Read(ref _state) != 0)
      {
         return new(LeaseError.LeaseLost(Resource));
      }

      FencingToken newToken;

      await _opGate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _state) != 0)
         {
            return new(LeaseError.LeaseLost(Resource));
         }

         ct.ThrowIfCancellationRequested();

         var opStartClockTicks = CaptureLocalClockTicks(_timeProvider);
         Result<LeaseGrant, LeaseError> result;

         try
         {
            result = await _store.DowngradeAsync(Resource, LeaseId, FencingToken, downgradeTtl, ct).ConfigureAwait(false);
         }
         catch (OperationCanceledException)
         {
            Volatile.Write(ref _fencingTokenUncertain, 1);
            throw;
         }

         if (result.Failed)
         {
            if (result.Error.Code == LeaseErrorCode.LeaseLost)
            {
               SignalLost(LeaseErrorCode.LeaseLost, serverConfirmed: true);
            }
            else if (result.Error.Code == LeaseErrorCode.StoreUnavailable)
            {
               Volatile.Write(ref _fencingTokenUncertain, 1);
            }

            return new(result.Error);
         }

         var grant = result.Success;
         newToken = grant.FencingToken;
         Volatile.Write(ref _mode, (int)LeaseMode.Read);
         Volatile.Write(ref _fencingTokenValue, newToken.Value);
         AdvanceExpiryMonotonically(grant.ExpiresAtUtc.UtcTicks);
         AdvanceLocalDeadlineMonotonically(opStartClockTicks, downgradeTtl.Ticks);
         RescheduleExpiryTimer();
         LeaseMetrics.RecordModeTransition(Resource.Kind.ToFastString(), upgraded: false);
         _emitEvent(LeaseEventKind.Downgraded, Resource, LeaseMode.Read, newToken, TimeSpan.Zero, null);
      }
      finally
      {
         _opGate.Release();
      }

      try
      {
         await _notificationBus.PublishReleasedAsync(Resource, CancellationToken.None).ConfigureAwait(false);
      }
      catch
      {
         // ignored
      }

      return new(newToken);
   }

   public async ValueTask<VoidResult<LeaseError>> ReleaseAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _serverReleased) != 0)
      {
         return new();
      }

      var priorState = Interlocked.CompareExchange(ref _state, 1, 0);

      if (priorState == 2)
      {
         await StopHeartbeatAsync().ConfigureAwait(false);
         await DisposeExpiryTimerAsync().ConfigureAwait(false);
         await TryBestEffortServerReleaseAfterClientLossAsync().ConfigureAwait(false);
         return new();
      }

      await StopHeartbeatAsync().ConfigureAwait(false);
      await DisposeExpiryTimerAsync().ConfigureAwait(false);

      VoidResult<LeaseError> result;
      FencingToken currentToken;
      LeaseMode currentMode;

      await _opGate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _serverReleased) != 0)
         {
            return new();
         }

         currentToken = FencingToken;
         currentMode = Mode;
         result = await _store.ReleaseAsync(Resource, LeaseId, currentToken, ct).ConfigureAwait(false);

         if (result.Failed
            && result.Error.Code == LeaseErrorCode.LeaseLost
            && Volatile.Read(ref _fencingTokenUncertain) != 0)
         {
            var revoked = await _store.ForceRevokeAsync(Resource, LeaseId, ct).ConfigureAwait(false);

            if (revoked.IsSuccess && revoked.Success > 0)
            {
               result = new();
            }
         }

         Volatile.Write(ref _serverReleased, 1);
      }
      finally
      {
         _opGate.Release();
      }

      CancelLostCtsQuietly();

      if (result.IsSuccess)
      {
         LeaseMetrics.RecordRelease(Resource.Kind.ToFastString());
         _emitEvent(LeaseEventKind.Released, Resource, currentMode, currentToken, TimeSpan.Zero, null);

         try
         {
            await _notificationBus.PublishReleasedAsync(Resource, CancellationToken.None).ConfigureAwait(false);
         }
         catch
         {
            // ignored
         }
      }
      else
      {
         _emitEvent(LeaseEventKind.Lost, Resource, currentMode, currentToken, TimeSpan.Zero, result.Error.Code);
      }

      return result;
   }

   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      try
      {
         await ReleaseAsync(CancellationToken.None).ConfigureAwait(false);
      }
      finally
      {
         await StopHeartbeatAsync().ConfigureAwait(false);
         await DisposeExpiryTimerAsync().ConfigureAwait(false);
         _heartbeatCts?.Dispose();

         CancellationTokenSource? toDispose;

         lock (_lostGate)
         {
            toDispose = _lostCts;
            _lostCts = null;
         }

         if (toDispose is not null)
         {
            try
            {
               if (!toDispose.IsCancellationRequested)
               {
                  toDispose.Cancel();
               }
            }
            catch (ObjectDisposedException)
            {
               // ignored
            }

            toDispose.Dispose();
         }
      }
   }

   private async Task RunHeartbeatLoopAsync(CancellationToken ct)
   {
      var effectiveTtlTicks = _ttl.Ticks - _safetyMargin.Ticks;
      var targetIntervalTicks = effectiveTtlTicks > 0
         ? (long)(effectiveTtlTicks * _renewRatio)
         : (long)(_ttl.Ticks * _renewRatio);
      var intervalTicks = Math.Max(TimeSpan.TicksPerMillisecond * 20, targetIntervalTicks);
      var interval = TimeSpan.FromTicks(intervalTicks);

      try
      {
         while (!ct.IsCancellationRequested && Volatile.Read(ref _state) == 0)
         {
            var hardDeadline = ComputeRemainingTime();

            if (hardDeadline <= TimeSpan.Zero)
            {
               SignalLost(LeaseErrorCode.LeaseLost, serverConfirmed: false);
               return;
            }

            var wait = interval;

            if (hardDeadline <= wait)
            {
               var scaledTicks = (long)(hardDeadline.Ticks * _renewRatio);
               wait = scaledTicks > 0 ? TimeSpan.FromTicks(scaledTicks) : TimeSpan.Zero;
            }

            if (wait > TimeSpan.Zero)
            {
               await Task.Delay(ClampTimerDelay(wait), _timeProvider, ct).ConfigureAwait(false);
            }

            if (ct.IsCancellationRequested || Volatile.Read(ref _state) != 0)
            {
               return;
            }

            var remainingBeforeRenew = ComputeRemainingTime();

            if (remainingBeforeRenew <= TimeSpan.Zero)
            {
               SignalLost(LeaseErrorCode.LeaseLost, serverConfirmed: false);
               return;
            }

            using var deadlineCts = new CancellationTokenSource(ClampTimerDelay(remainingBeforeRenew), _timeProvider);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, deadlineCts.Token);

            try
            {
               var renew = await RenewAsync(_ttl, linkedCts.Token).ConfigureAwait(false);

               if (renew.Failed)
               {
                  return;
               }
            }
            catch (OperationCanceledException) when (deadlineCts.IsCancellationRequested && !ct.IsCancellationRequested)
            {
               SignalLost(LeaseErrorCode.LeaseLost, serverConfirmed: false);
               return;
            }
         }
      }
      catch (OperationCanceledException)
      {
         // ignored
      }
      catch
      {
         SignalLost(LeaseErrorCode.StoreUnavailable, serverConfirmed: false);
      }
   }

   private void OnExpiryTimerElapsed()
   {
      if (Volatile.Read(ref _state) != 0 || Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      var remaining = ComputeRemainingTime();

      if (remaining > TimeSpan.Zero)
      {
         RescheduleExpiryTimer();
         return;
      }

      SignalLost(LeaseErrorCode.LeaseLost, serverConfirmed: false);
   }

   private void RescheduleExpiryTimer()
   {
      if (_expiryTimer is null || Volatile.Read(ref _state) != 0 || Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      var remaining = ComputeRemainingTime();

      try
      {
         _expiryTimer.Change(
            remaining > TimeSpan.Zero ? ClampTimerDelay(remaining) : TimeSpan.Zero,
            Timeout.InfiniteTimeSpan);
      }
      catch (ObjectDisposedException)
      {
         // ignored
      }
   }

   private void SignalLost(LeaseErrorCode errorCode, bool serverConfirmed)
   {
      if (serverConfirmed)
      {
         Volatile.Write(ref _serverConfirmedLost, 1);
      }

      if (Interlocked.CompareExchange(ref _state, 2, 0) != 0)
      {
         return;
      }

      LeaseMetrics.RecordLoss(Resource.Kind.ToFastString());
      _emitEvent(LeaseEventKind.Lost, Resource, Mode, FencingToken, TimeSpan.Zero, errorCode);
      CancelLostCtsQuietly();
   }

   private void CancelLostCtsQuietly()
   {
      CancellationTokenSource? cts;

      lock (_lostGate)
      {
         cts = _lostCts;
      }

      if (cts is not null)
      {
         try
         {
            cts.Cancel();
         }
         catch (ObjectDisposedException)
         {
            // ignored
         }
      }
   }

   private async ValueTask TryBestEffortServerReleaseAfterClientLossAsync()
   {
      if (Interlocked.Exchange(ref _serverConfirmedLost, 1) != 0)
      {
         Volatile.Write(ref _serverReleased, 1);
         return;
      }

      try
      {
         await _opGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);

         try
         {
            if (Volatile.Read(ref _serverReleased) != 0)
            {
               return;
            }

            var released = await _store.ReleaseAsync(Resource, LeaseId, FencingToken, CancellationToken.None).ConfigureAwait(false);

            if (released.Failed
               && released.Error.Code == LeaseErrorCode.LeaseLost
               && Volatile.Read(ref _fencingTokenUncertain) != 0)
            {
               var revoked = await _store.ForceRevokeAsync(Resource, LeaseId, CancellationToken.None).ConfigureAwait(false);

               if (revoked.IsSuccess && revoked.Success > 0)
               {
                  released = new();
               }
            }

            Volatile.Write(ref _serverReleased, 1);

            if (released.IsSuccess)
            {
               await _notificationBus.PublishReleasedAsync(Resource, CancellationToken.None).ConfigureAwait(false);
            }
         }
         finally
         {
            _opGate.Release();
         }
      }
      catch
      {
         // ignored
      }
   }

   private async ValueTask StopHeartbeatAsync()
   {
      if (_heartbeatCts is null)
      {
         return;
      }

      try
      {
         await _heartbeatCts.CancelAsync().ConfigureAwait(false);

         if (_heartbeatTask is not null)
         {
            await _heartbeatTask.ConfigureAwait(false);
         }
      }
      catch (OperationCanceledException)
      {
         // ignored
      }
      catch (ObjectDisposedException)
      {
         // ignored
      }
   }

   private async ValueTask DisposeExpiryTimerAsync()
   {
      if (_expiryTimer is null)
      {
         return;
      }

      try
      {
         await _expiryTimer.DisposeAsync().ConfigureAwait(false);
      }
      catch (ObjectDisposedException)
      {
         // ignored
      }
   }

   private TimeSpan ComputeRemainingTime()
   {
      long anchor;
      long durationTicks;

      lock (_deadlineGate)
      {
         anchor = _localAnchorTicks;
         durationTicks = _localDurationTicks;
      }

      if (durationTicks <= 0)
      {
         return TimeSpan.Zero;
      }

      var effectiveDurationTicks = durationTicks - _safetyMargin.Ticks;

      if (effectiveDurationTicks <= 0)
      {
         return TimeSpan.Zero;
      }

      var elapsedTicks = _useMonotonicClock
         ? _timeProvider.GetElapsedTime(anchor).Ticks
         : _timeProvider.GetUtcNow().UtcTicks - anchor;

      if (elapsedTicks < 0)
      {
         elapsedTicks = 0;
      }

      var remainingTicks = effectiveDurationTicks - elapsedTicks;
      return remainingTicks > 0 ? TimeSpan.FromTicks(remainingTicks) : TimeSpan.Zero;
   }

   private void AdvanceLocalDeadlineMonotonically(long newAnchorTicks, long newDurationTicks)
   {
      lock (_deadlineGate)
      {
         var elapsedSinceOldAnchor = _useMonotonicClock
            ? _timeProvider.GetElapsedTime(_localAnchorTicks, newAnchorTicks).Ticks
            : newAnchorTicks - _localAnchorTicks;

         var oldRemainingAtNewAnchor = _localDurationTicks - elapsedSinceOldAnchor;

         if (newDurationTicks > oldRemainingAtNewAnchor)
         {
            _localAnchorTicks = newAnchorTicks;
            _localDurationTicks = newDurationTicks;
         }
      }
   }

   private void AdvanceExpiryMonotonically(long candidateTicks)
   {
      while (true)
      {
         var current = Interlocked.Read(ref _expiresAtUtcTicks);

         if (candidateTicks <= current)
         {
            return;
         }

         if (Interlocked.CompareExchange(ref _expiresAtUtcTicks, candidateTicks, current) == current)
         {
            return;
         }
      }
   }

   private static TimeSpan ClampTimerDelay(TimeSpan delay)
      => delay > MaxTimerDueTime ? MaxTimerDueTime : delay;
}
