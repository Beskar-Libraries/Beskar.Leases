using System.Collections.Concurrent;
using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.DependencyInjection;
using Beskar.Leases.Diagnostics;
using Beskar.Leases.Storage;
using Beskar.Memory.Results;

namespace Beskar.Leases.Execution;

/// <summary>
/// Default high-performance implementation of <see cref="ILeaseManager"/> supporting exclusive locks,
/// writer-fair reader-writer locks with upgrade/downgrade, counting semaphores, re-entrant async flows,
/// deadlock-free multi-locks, bulk owner eviction, automatic heartbeat renewal, and live watchers.
/// </summary>
public sealed class LeaseManager : ILeaseManager
{
   private readonly ILeaseStore _store;
   private readonly ILeaseNotificationBus _notificationBus;
   private readonly LeaseManagerOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly Lock _observerGate = new();
   private readonly List<ILeaseObserver> _observers = [];
   private readonly AsyncLocal<ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>?> _reentrantFlow = new();
   private readonly bool _ownsStore;
   private readonly bool _ownsNotificationBus;
   private ILeaseObserver[] _observerSnapshot;
   private long _leaseSequence;
   private int _disposed;

   /// <summary>Initializes a new <see cref="LeaseManager"/>.</summary>
   public LeaseManager(
      ILeaseStore store,
      LeaseManagerOptions? options = null,
      ILeaseNotificationBus? notificationBus = null,
      TimeProvider? timeProvider = null,
      IEnumerable<ILeaseObserver>? observers = null,
      bool ownsStore = false,
      bool ownsNotificationBus = false)
   {
      ArgumentNullException.ThrowIfNull(store);

      _store = store;
      _options = options ?? new LeaseManagerOptions();
      _notificationBus = notificationBus ?? NullLeaseNotificationBus.Instance;
      _timeProvider = timeProvider ?? TimeProvider.System;

      if (observers is not null)
      {
         _observers.AddRange(observers);
      }

      _observerSnapshot = [.. _observers];
      _ownsStore = ownsStore;
      _ownsNotificationBus = ownsNotificationBus;
   }

   /// <summary>Creates a fluent <see cref="LeaseBuilder"/> for composing a standalone <see cref="LeaseManager"/> without DI.</summary>
   public static LeaseBuilder CreateBuilder() => new();

   /// <inheritdoc />
   public string OwnerId => _options.OwnerId;

   /// <inheritdoc />
   public ILeaseStore Store => _store;

   /// <inheritdoc />
   public LeaseManagerOptions Options => _options;

   internal TimeProvider TimeProvider => _timeProvider;

   /// <inheritdoc />
   public ValueTask<Result<ILeaseHandle, LeaseError>> TryAcquireAsync(
      LeaseResource resource,
      LeaseMode mode = LeaseMode.Exclusive,
      int maxConcurrency = 1,
      LeaseAcquireOptions options = default,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();

      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap = null;

      if (options.AllowReentry)
      {
         flowMap = EnsureFlowMap();

         if (TryReenter(flowMap, resource, mode, out var reentrantHandle))
         {
            return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(reentrantHandle!));
         }
      }

      return TryAcquireWithFlowMapAsync(resource, mode, maxConcurrency, options, flowMap, ct);
   }

   /// <inheritdoc />
   public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireAsync(
      LeaseResource resource,
      LeaseMode mode = LeaseMode.Exclusive,
      int maxConcurrency = 1,
      LeaseAcquireOptions options = default,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();

      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap = null;

      if (options.AllowReentry)
      {
         flowMap = EnsureFlowMap();

         if (TryReenter(flowMap, resource, mode, out var reentrantHandle))
         {
            return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(reentrantHandle!));
         }
      }

      var firstAttempt = TryAcquireWithFlowMapAsync(resource, mode, maxConcurrency, options, flowMap, ct);

      if (firstAttempt.IsCompletedSuccessfully)
      {
         var firstResult = firstAttempt.Result;

         if (firstResult.IsSuccess || firstResult.Error.Code != LeaseErrorCode.AlreadyHeld)
         {
            return ValueTask.FromResult(firstResult);
         }

         return AcquireWaitLoopAsync(resource, mode, maxConcurrency, options, flowMap, ct);
      }

      return AcquireFromPendingFirstAttemptAsync(firstAttempt, resource, mode, maxConcurrency, options, flowMap, ct);
   }

   /// <inheritdoc />
   public async ValueTask<Result<IMultiLeaseHandle, LeaseError>> AcquireAllAsync(
      IReadOnlyList<LeaseResource> resources,
      LeaseAcquireOptions options = default,
      CancellationToken ct = default)
   {
      ArgumentNullException.ThrowIfNull(resources);
      ct.ThrowIfCancellationRequested();

      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (resources.Count == 0)
      {
         return new(LeaseError.InvalidResource("At least one resource must be specified for AcquireAllAsync."));
      }

      var distinct = new List<LeaseResource>(resources.Count);

      for (var i = 0; i < resources.Count; i++)
      {
         var item = resources[i];

         if (!distinct.Contains(item))
         {
            distinct.Add(item);
         }
      }

      distinct.Sort();

      var acquired = new List<ILeaseHandle>(distinct.Count);

      try
      {
         for (var i = 0; i < distinct.Count; i++)
         {
            var result = await AcquireAsync(distinct[i], LeaseMode.Exclusive, 1, options, ct).ConfigureAwait(false);

            if (result.Failed)
            {
               await ReleaseAllQuietlyAsync(acquired).ConfigureAwait(false);
               return new(result.Error);
            }

            acquired.Add(result.Success);
         }

         return new(new MultiLeaseHandle([.. acquired]));
      }
      catch
      {
         await ReleaseAllQuietlyAsync(acquired).ConfigureAwait(false);
         throw;
      }
   }

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default)
      => _store.InspectAsync(resource, ct);

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default)
      => _store.ListActiveAsync(kindFilter, scopePrefix, ct);

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
      => _store.ListByOwnerAsync(ownerId, ct);

   /// <inheritdoc />
   public async ValueTask<Result<int, LeaseError>> ForceRevokeAsync(
      LeaseResource resource,
      string? leaseId = null,
      CancellationToken ct = default)
   {
      var result = await _store.ForceRevokeAsync(resource, leaseId, ct).ConfigureAwait(false);

      if (result.IsSuccess && result.Success > 0)
      {
         EmitEvent(LeaseEventKind.ForceRevoked, resource, LeaseMode.Exclusive, FencingToken.Zero, TimeSpan.Zero, null);

         try
         {
            await _notificationBus.PublishReleasedAsync(resource, CancellationToken.None).ConfigureAwait(false);
         }
         catch
         {
            // ignored
         }
      }

      return result;
   }

   /// <inheritdoc />
   public async ValueTask<Result<int, LeaseError>> RevokeByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
   {
      var result = await _store.RevokeByOwnerAsync(ownerId, ct).ConfigureAwait(false);

      if (result.Failed)
      {
         return new(result.Error);
      }

      var resources = result.Success;

      for (var i = 0; i < resources.Count; i++)
      {
         var affected = resources[i];
         EmitEvent(LeaseEventKind.OwnerRevoked, affected, LeaseMode.Exclusive, FencingToken.Zero, TimeSpan.Zero, null);

         try
         {
            await _notificationBus.PublishReleasedAsync(affected, CancellationToken.None).ConfigureAwait(false);
         }
         catch
         {
         }
      }

      return new(resources.Count);
   }

   /// <inheritdoc />
   public IDisposable Subscribe(ILeaseObserver observer)
   {
      ArgumentNullException.ThrowIfNull(observer);

      lock (_observerGate)
      {
         _observers.Add(observer);
         _observerSnapshot = [.. _observers];
      }

      return new LeaseObserverSubscription(observer, Unsubscribe);
   }

   /// <inheritdoc />
   public ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default)
      => _store.PurgeExpiredAsync(ct);

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      if (_ownsNotificationBus)
      {
         await _notificationBus.DisposeAsync().ConfigureAwait(false);
      }

      if (_ownsStore)
      {
         await _store.DisposeAsync().ConfigureAwait(false);
      }
   }

   internal void EmitEvent(
      LeaseEventKind kind,
      LeaseResource resource,
      LeaseMode mode,
      FencingToken token,
      TimeSpan duration,
      LeaseErrorCode? errorCode)
   {
      var snapshot = Volatile.Read(ref _observerSnapshot);

      if (snapshot.Length == 0)
      {
         return;
      }

      var ev = new LeaseEvent(kind, resource, mode, _options.OwnerId, token, _timeProvider.GetUtcNow(), duration, errorCode);

      for (var i = 0; i < snapshot.Length; i++)
      {
         try
         {
            snapshot[i].OnEvent(in ev);
         }
         catch
         {
         }
      }
   }

   private ValueTask<Result<ILeaseHandle, LeaseError>> TryAcquireWithFlowMapAsync(
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      LeaseAcquireOptions options,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap,
      CancellationToken ct)
   {
      var ttl = ResolvePositive(options.Ttl, _options.DefaultTtl);
      var autoRenew = options.AutoRenew ?? _options.AutoRenew;
      var leaseId = NextLeaseId();
      var request = new LeaseAcquireRequest(resource, mode, _options.OwnerId, leaseId, ttl, maxConcurrency, options.Metadata);

      var task = _store.TryAcquireAsync(request, ct);

      if (task.IsCompletedSuccessfully)
      {
         return ValueTask.FromResult(FinalizeTryAcquire(task.Result, resource, mode, ttl, autoRenew, flowMap));
      }

      return AwaitTryAcquireAsync(task, resource, mode, ttl, autoRenew, flowMap);
   }

   private async ValueTask<Result<ILeaseHandle, LeaseError>> AcquireFromPendingFirstAttemptAsync(
      ValueTask<Result<ILeaseHandle, LeaseError>> firstAttemptTask,
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      LeaseAcquireOptions options,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap,
      CancellationToken ct)
   {
      var firstAttempt = await firstAttemptTask.ConfigureAwait(false);

      if (firstAttempt.IsSuccess || firstAttempt.Error.Code != LeaseErrorCode.AlreadyHeld)
      {
         return firstAttempt;
      }

      return await AcquireWaitLoopAsync(resource, mode, maxConcurrency, options, flowMap, ct).ConfigureAwait(false);
   }

   private async ValueTask<Result<ILeaseHandle, LeaseError>> AcquireWaitLoopAsync(
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      LeaseAcquireOptions options,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap,
      CancellationToken ct)
   {
      var startTimestamp = _timeProvider.GetTimestamp();
      var acquireTimeout = ResolveNonNegative(options.AcquireTimeout, _options.DefaultAcquireTimeout);

      if (acquireTimeout <= TimeSpan.Zero)
      {
         LeaseMetrics.RecordContention(resource.Kind.ToFastString(), timedOut: true);
         EmitEvent(LeaseEventKind.TimedOut, resource, mode, FencingToken.Zero, TimeSpan.Zero, LeaseErrorCode.Timeout);
         return new(LeaseError.Timeout(resource));
      }

      var deadlineTicks = _timeProvider.GetUtcNow().UtcTicks + acquireTimeout.Ticks;
      var pollDelayMs = Math.Max(1.0, _options.PollingInterval.TotalMilliseconds);
      var maxPollMs = Math.Max(pollDelayMs, _options.MaxPollingInterval.TotalMilliseconds);

      while (true)
      {
         var remainingTicks = deadlineTicks - _timeProvider.GetUtcNow().UtcTicks;

         if (remainingTicks <= 0)
         {
            var elapsed = _timeProvider.GetElapsedTime(startTimestamp);
            LeaseMetrics.RecordContention(resource.Kind.ToFastString(), timedOut: true);
            EmitEvent(LeaseEventKind.TimedOut, resource, mode, FencingToken.Zero, elapsed, LeaseErrorCode.Timeout);
            return new(LeaseError.Timeout(resource));
         }

         var remaining = TimeSpan.FromTicks(remainingTicks);

         if (_store is IWaitableLeaseStore waitable)
         {
            var storeWait = TimeSpan.FromMilliseconds(Math.Min(remaining.TotalMilliseconds, maxPollMs));
            await waitable.WaitForReleaseAsync(resource, storeWait, mode, ct).ConfigureAwait(false);
         }
         else if (_notificationBus is not NullLeaseNotificationBus)
         {
            var busWait = TimeSpan.FromMilliseconds(Math.Min(remaining.TotalMilliseconds, maxPollMs));
            await _notificationBus.WaitForReleaseAsync(resource, busWait, ct).ConfigureAwait(false);
         }
         else
         {
            var sleepMs = Math.Min(remaining.TotalMilliseconds, pollDelayMs);

            if (sleepMs > 0)
            {
               await Task.Delay(TimeSpan.FromMilliseconds(sleepMs), _timeProvider, ct).ConfigureAwait(false);
            }

            pollDelayMs = Math.Min(maxPollMs, pollDelayMs * 1.5);
         }

         var attempt = await TryAcquireWithFlowMapAsync(resource, mode, maxConcurrency, options, flowMap, ct).ConfigureAwait(false);

         if (attempt.IsSuccess)
         {
            var waitElapsed = _timeProvider.GetElapsedTime(startTimestamp);
            LeaseMetrics.RecordAcquireWait(resource.Kind.ToFastString(), waitElapsed.TotalMilliseconds);
            return attempt;
         }

         if (attempt.Error.Code != LeaseErrorCode.AlreadyHeld)
         {
            return attempt;
         }
      }
   }

   private void Unsubscribe(ILeaseObserver observer)
   {
      lock (_observerGate)
      {
         _observers.Remove(observer);
         _observerSnapshot = [.. _observers];
      }
   }

   private ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry> EnsureFlowMap()
   {
      var existing = _reentrantFlow.Value;

      if (existing is not null)
      {
         return existing;
      }

      var created = new ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>();
      _reentrantFlow.Value = created;
      return created;
   }

   private bool TryReenter(
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry> map,
      LeaseResource resource,
      LeaseMode requestedMode,
      out ILeaseHandle? handle)
   {
      if (map.TryGetValue(resource, out var entry) && !entry.RootHandle.IsLost)
      {
         var compatible = entry.RootHandle.Mode == LeaseMode.Exclusive
            || (entry.RootHandle.Mode == LeaseMode.Read && requestedMode == LeaseMode.Read);

         if (compatible)
         {
            Interlocked.Increment(ref entry.ReferenceCount);
            EmitEvent(LeaseEventKind.Reentered, resource, entry.RootHandle.Mode, entry.RootHandle.FencingToken, TimeSpan.Zero, null);
            handle = new ReentrantLeaseHandle(entry, RemoveReentrantEntry);
            return true;
         }
      }

      handle = null;
      return false;
   }

   private static void RemoveReentrantEntry(LeaseResource resource, ReentrantLeaseEntry entry)
   {
      entry.FlowMap.TryRemove(new KeyValuePair<LeaseResource, ReentrantLeaseEntry>(resource, entry));
   }

   private async ValueTask<Result<ILeaseHandle, LeaseError>> AwaitTryAcquireAsync(
      ValueTask<Result<LeaseGrant, LeaseError>> pending,
      LeaseResource resource,
      LeaseMode mode,
      TimeSpan ttl,
      bool autoRenew,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap)
   {
      var result = await pending.ConfigureAwait(false);
      return FinalizeTryAcquire(result, resource, mode, ttl, autoRenew, flowMap);
   }

   private Result<ILeaseHandle, LeaseError> FinalizeTryAcquire(
      Result<LeaseGrant, LeaseError> grantResult,
      LeaseResource resource,
      LeaseMode mode,
      TimeSpan ttl,
      bool autoRenew,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap)
   {
      if (grantResult.Failed)
      {
         if (grantResult.Error.Code == LeaseErrorCode.AlreadyHeld)
         {
            LeaseMetrics.RecordContention(resource.Kind.ToFastString(), timedOut: false);
            EmitEvent(LeaseEventKind.Contended, resource, mode, FencingToken.Zero, TimeSpan.Zero, LeaseErrorCode.AlreadyHeld);
         }
         else
         {
            LeaseMetrics.RecordStoreError(grantResult.Error.Code.ToFastString());
            EmitEvent(LeaseEventKind.StoreError, resource, mode, FencingToken.Zero, TimeSpan.Zero, grantResult.Error.Code);
         }

         return new(grantResult.Error);
      }

      var grant = grantResult.Success;
      LeaseMetrics.RecordAcquisition(resource.Kind.ToFastString(), mode.ToFastString());
      EmitEvent(LeaseEventKind.Acquired, resource, mode, grant.FencingToken, TimeSpan.Zero, null);

      var rootHandle = new LeaseHandle(
         grant,
         ttl,
         autoRenew,
         _options.RenewRatio,
         _options.ExpirySafetyMargin,
         _store,
         _notificationBus,
         _timeProvider,
         EmitEvent);

      if (flowMap is null)
      {
         return new(rootHandle);
      }

      var entry = new ReentrantLeaseEntry
      {
         RootHandle = rootHandle,
         FlowMap = flowMap,
         ReferenceCount = 1
      };

      flowMap[resource] = entry;
      return new(new ReentrantLeaseHandle(entry, RemoveReentrantEntry));
   }

   private string NextLeaseId()
   {
      var seq = Interlocked.Increment(ref _leaseSequence);
      return $"{_options.OwnerId}:{seq.ToString(CultureInfo.InvariantCulture)}";
   }

   private static async ValueTask ReleaseAllQuietlyAsync(List<ILeaseHandle> acquired)
   {
      for (var i = acquired.Count - 1; i >= 0; i--)
      {
         try
         {
            await acquired[i].DisposeAsync().ConfigureAwait(false);
         }
         catch
         {
         }
      }
   }

   private static TimeSpan ResolvePositive(TimeSpan? requested, TimeSpan fallback)
   {
      var value = requested ?? fallback;
      return value > TimeSpan.Zero ? value : fallback;
   }

   private static TimeSpan ResolveNonNegative(TimeSpan? requested, TimeSpan fallback)
      => requested ?? fallback;
}
