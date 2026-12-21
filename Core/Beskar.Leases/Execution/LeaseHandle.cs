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

   private readonly ILeaseStore _store;
   private readonly ILeaseNotificationBus _notificationBus;
   private readonly TimeProvider _timeProvider;
   private readonly TimeSpan _ttl;
   private readonly double _renewRatio;
   private readonly TimeSpan _safetyMargin;
   private readonly Action<LeaseEventKind, LeaseResource, LeaseMode, FencingToken, TimeSpan, LeaseErrorCode?> _emitEvent;
   private readonly CancellationTokenSource? _heartbeatCts;
   private readonly Task? _heartbeatTask;

   private CancellationTokenSource? _lostCts;
   private int _mode;
   private ulong _fencingTokenValue;
   private long _expiresAtUtcTicks;
   private int _state;
   private int _disposed;

   public LeaseHandle(
      LeaseGrant grant,
      TimeSpan ttl,
      bool autoRenew,
      double renewRatio,
      TimeSpan safetyMargin,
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
      _ttl = ttl;
      _renewRatio = Math.Clamp(renewRatio, 0.2, 0.75);
      _safetyMargin = safetyMargin > TimeSpan.Zero ? safetyMargin : TimeSpan.Zero;
      _emitEvent = emitEvent;

      if (autoRenew && ttl >= TimeSpan.FromMilliseconds(80))
      {
         _lostCts = new CancellationTokenSource();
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
         if (Volatile.Read(ref _state) != 0)
         {
            return CanceledToken;
         }

         var existing = Volatile.Read(ref _lostCts);

         if (existing is not null)
         {
            return existing.Token;
         }

         var created = new CancellationTokenSource();
         var prior = Interlocked.CompareExchange(ref _lostCts, created, null);

         if (prior is not null)
         {
            created.Dispose();
            return prior.Token;
         }

         if (Volatile.Read(ref _state) != 0)
         {
            try
            {
               created.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
         }

         return created.Token;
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

         var cts = Volatile.Read(ref _lostCts);

         if (cts is not null && cts.IsCancellationRequested)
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

         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var remainingTicks = Interlocked.Read(ref _expiresAtUtcTicks) - _safetyMargin.Ticks - nowTicks;
         return remainingTicks > 0 ? TimeSpan.FromTicks(remainingTicks) : TimeSpan.Zero;
      }
   }

   public bool IsExpiringSoon(TimeSpan margin)
      => RemainingTime <= margin;

   public async ValueTask<VoidResult<LeaseError>> RenewAsync(TimeSpan? extension = null, CancellationToken ct = default)
   {
      if (Volatile.Read(ref _state) != 0)
      {
         return new(LeaseError.LeaseLost(Resource));
      }

      var renewTtl = extension ?? _ttl;
      var ttlValidation = LeaseValidation.ValidateTtl(renewTtl);

      if (ttlValidation.Failed)
      {
         return ttlValidation;
      }

      var currentToken = FencingToken;
      var result = await _store.RenewAsync(Resource, LeaseId, currentToken, renewTtl, ct).ConfigureAwait(false);
      var kindName = Resource.Kind.ToFastString();

      if (result.Failed)
      {
         LeaseMetrics.RecordRenewal(kindName, succeeded: false);
         SignalLost(result.Error.Code);
         return new(result.Error);
      }

      Interlocked.Exchange(ref _expiresAtUtcTicks, result.Success.UtcTicks);
      LeaseMetrics.RecordRenewal(kindName, succeeded: true);
      _emitEvent(LeaseEventKind.Renewed, Resource, Mode, currentToken, TimeSpan.Zero, null);
      return new();
   }

   public async ValueTask<Result<FencingToken, LeaseError>> UpgradeToWriteAsync(TimeSpan? ttl = null, CancellationToken ct = default)
   {
      if (Volatile.Read(ref _state) != 0)
      {
         return new(LeaseError.LeaseLost(Resource));
      }

      var upgradeTtl = ttl ?? _ttl;
      var result = await _store.UpgradeAsync(Resource, LeaseId, FencingToken, upgradeTtl, ct).ConfigureAwait(false);

      if (result.Failed)
      {
         if (result.Error.Code == LeaseErrorCode.LeaseLost)
         {
            SignalLost(LeaseErrorCode.LeaseLost);
         }

         return new(result.Error);
      }

      var grant = result.Success;
      Volatile.Write(ref _mode, (int)LeaseMode.Exclusive);
      Volatile.Write(ref _fencingTokenValue, grant.FencingToken.Value);
      Interlocked.Exchange(ref _expiresAtUtcTicks, grant.ExpiresAtUtc.UtcTicks);
      LeaseMetrics.RecordModeTransition(Resource.Kind.ToFastString(), upgraded: true);
      _emitEvent(LeaseEventKind.Upgraded, Resource, LeaseMode.Exclusive, grant.FencingToken, TimeSpan.Zero, null);
      return new(grant.FencingToken);
   }

   public async ValueTask<Result<FencingToken, LeaseError>> DowngradeToReadAsync(TimeSpan? ttl = null, CancellationToken ct = default)
   {
      if (Volatile.Read(ref _state) != 0)
      {
         return new(LeaseError.LeaseLost(Resource));
      }

      var downgradeTtl = ttl ?? _ttl;
      var result = await _store.DowngradeAsync(Resource, LeaseId, FencingToken, downgradeTtl, ct).ConfigureAwait(false);

      if (result.Failed)
      {
         if (result.Error.Code == LeaseErrorCode.LeaseLost)
         {
            SignalLost(LeaseErrorCode.LeaseLost);
         }

         return new(result.Error);
      }

      var grant = result.Success;
      Volatile.Write(ref _mode, (int)LeaseMode.Read);
      Volatile.Write(ref _fencingTokenValue, grant.FencingToken.Value);
      Interlocked.Exchange(ref _expiresAtUtcTicks, grant.ExpiresAtUtc.UtcTicks);
      LeaseMetrics.RecordModeTransition(Resource.Kind.ToFastString(), upgraded: false);
      _emitEvent(LeaseEventKind.Downgraded, Resource, LeaseMode.Read, grant.FencingToken, TimeSpan.Zero, null);

      try
      {
         await _notificationBus.PublishReleasedAsync(Resource, CancellationToken.None).ConfigureAwait(false);
      }
      catch
      {
      }

      return new(grant.FencingToken);
   }

   public async ValueTask<VoidResult<LeaseError>> ReleaseAsync(CancellationToken ct = default)
   {
      if (Interlocked.CompareExchange(ref _state, 1, 0) != 0)
      {
         return new();
      }

      await StopHeartbeatAsync().ConfigureAwait(false);

      var currentToken = FencingToken;
      var result = await _store.ReleaseAsync(Resource, LeaseId, currentToken, ct).ConfigureAwait(false);

      CancelLostCtsQuietly();

      if (result.IsSuccess)
      {
         LeaseMetrics.RecordRelease(Resource.Kind.ToFastString());
         _emitEvent(LeaseEventKind.Released, Resource, Mode, currentToken, TimeSpan.Zero, null);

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
         _emitEvent(LeaseEventKind.Lost, Resource, Mode, currentToken, TimeSpan.Zero, result.Error.Code);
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
         _heartbeatCts?.Dispose();
         Volatile.Read(ref _lostCts)?.Dispose();
      }
   }

   private async Task RunHeartbeatLoopAsync(CancellationToken ct)
   {
      var intervalTicks = Math.Max(TimeSpan.TicksPerMillisecond * 20, (long)(_ttl.Ticks * _renewRatio));
      var interval = TimeSpan.FromTicks(intervalTicks);

      try
      {
         while (!ct.IsCancellationRequested && Volatile.Read(ref _state) == 0)
         {
            var hardDeadline = RemainingTime;

            if (hardDeadline <= TimeSpan.Zero)
            {
               SignalLost(LeaseErrorCode.LeaseLost);
               return;
            }

            var wait = hardDeadline < interval ? hardDeadline : interval;
            await Task.Delay(wait, _timeProvider, ct).ConfigureAwait(false);

            if (ct.IsCancellationRequested || Volatile.Read(ref _state) != 0)
            {
               return;
            }

            var renew = await RenewAsync(_ttl, ct).ConfigureAwait(false);

            if (renew.Failed)
            {
               return;
            }
         }
      }
      catch (OperationCanceledException)
      {
      }
      catch
      {
         SignalLost(LeaseErrorCode.StoreUnavailable);
      }
   }

   private void SignalLost(LeaseErrorCode errorCode)
   {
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
      var cts = Volatile.Read(ref _lostCts);

      if (cts is not null)
      {
         try
         {
            cts.Cancel();
         }
         catch (ObjectDisposedException)
         {
         }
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
      }
   }
}
