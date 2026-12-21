using System.Collections.Concurrent;
using System.Security.Cryptography;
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
   private readonly ILeaseObserver[] _ownedObservers;
   private readonly AsyncLocal<ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>?> _reentrantFlow = new();
   private readonly bool _ownsStore;
   private readonly bool _ownsNotificationBus;
   private ILeaseObserver[] _observerSnapshot;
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
      : this(store, options, notificationBus, timeProvider, observers, ownedObservers: null, ownsStore, ownsNotificationBus)
   {
   }

   internal LeaseManager(
      ILeaseStore store,
      LeaseManagerOptions? options,
      ILeaseNotificationBus? notificationBus,
      TimeProvider? timeProvider,
      IEnumerable<ILeaseObserver>? observers,
      IReadOnlyList<ILeaseObserver>? ownedObservers,
      bool ownsStore,
      bool ownsNotificationBus)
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
      _ownedObservers = ownedObservers is { Count: > 0 } ? [.. ownedObservers] : [];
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

      var ttlValidation = ValidateRequestedTtl(options.Ttl, out var resolvedTtl);

      if (ttlValidation.Failed)
      {
         return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(ttlValidation.Error));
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

      return TryAcquireWithFlowMapAsync(resource, mode, maxConcurrency, resolvedTtl, options, flowMap, ct);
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

      var ttlValidation = ValidateRequestedTtl(options.Ttl, out var resolvedTtl);

      if (ttlValidation.Failed)
      {
         return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(ttlValidation.Error));
      }

      var timeoutValidation = ValidateRequestedTimeout(options.AcquireTimeout, out var resolvedTimeout);

      if (timeoutValidation.Failed)
      {
         return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(timeoutValidation.Error));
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

      return AcquireWithFlowMapAsync(resource, mode, maxConcurrency, resolvedTtl, resolvedTimeout, options, flowMap, ct);
   }

   /// <inheritdoc />
   public ValueTask<Result<IMultiLeaseHandle, LeaseError>> AcquireAllAsync(
      IReadOnlyList<LeaseResource> resources,
      LeaseAcquireOptions options = default,
      CancellationToken ct = default)
   {
      ArgumentNullException.ThrowIfNull(resources);
      ct.ThrowIfCancellationRequested();

      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<IMultiLeaseHandle, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      if (resources.Count == 0)
      {
         return ValueTask.FromResult<Result<IMultiLeaseHandle, LeaseError>>(
            new(LeaseError.InvalidResource("At least one resource must be specified for AcquireAllAsync.")));
      }

      var ttlValidation = ValidateRequestedTtl(options.Ttl, out var resolvedTtl);

      if (ttlValidation.Failed)
      {
         return ValueTask.FromResult<Result<IMultiLeaseHandle, LeaseError>>(new(ttlValidation.Error));
      }

      var timeoutValidation = ValidateRequestedTimeout(options.AcquireTimeout, out var resolvedTimeout);

      if (timeoutValidation.Failed)
      {
         return ValueTask.FromResult<Result<IMultiLeaseHandle, LeaseError>>(new(timeoutValidation.Error));
      }

      var flowMap = options.AllowReentry ? EnsureFlowMap() : null;
      return AcquireAllCoreAsync(resources, resolvedTtl, resolvedTimeout, options, flowMap, ct);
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
         EmitEvent(LeaseEventKind.OwnerRevoked, affected, LeaseMode.Exclusive, FencingToken.Zero, TimeSpan.Zero, null, targetOwnerId: ownerId);

         try
         {
            await _notificationBus.PublishReleasedAsync(affected, CancellationToken.None).ConfigureAwait(false);
         }
         catch
         {
            // ignored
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

      for (var i = 0; i < _ownedObservers.Length; i++)
      {
         var observer = _ownedObservers[i];

         try
         {
            if (observer is IAsyncDisposable asyncDisposable)
            {
               await asyncDisposable.DisposeAsync().ConfigureAwait(false);
            }
            else if (observer is IDisposable disposable)
            {
               disposable.Dispose();
            }
         }
         catch
         {
            // ignored
         }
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
      => EmitEvent(kind, resource, mode, token, duration, errorCode, targetOwnerId: null);

   internal void EmitEvent(
      LeaseEventKind kind,
      LeaseResource resource,
      LeaseMode mode,
      FencingToken token,
      TimeSpan duration,
      LeaseErrorCode? errorCode,
      string? targetOwnerId)
   {
      var snapshot = Volatile.Read(ref _observerSnapshot);

      if (snapshot.Length == 0)
      {
         return;
      }

      var ev = new LeaseEvent(kind, resource, mode, _options.OwnerId, token, _timeProvider.GetUtcNow(), duration, errorCode, targetOwnerId);

      for (var i = 0; i < snapshot.Length; i++)
      {
         try
         {
            snapshot[i].OnEvent(in ev);
         }
         catch
         {
            // ignored
         }
      }
   }

   private ValueTask<Result<ILeaseHandle, LeaseError>> AcquireWithFlowMapAsync(
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      TimeSpan resolvedTtl,
      TimeSpan resolvedTimeout,
      LeaseAcquireOptions options,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap,
      CancellationToken ct)
   {
      var firstAttempt = TryAcquireWithFlowMapAsync(resource, mode, maxConcurrency, resolvedTtl, options, flowMap, ct);

      if (firstAttempt.IsCompletedSuccessfully)
      {
         var firstResult = firstAttempt.Result;

         if (firstResult.IsSuccess || firstResult.Error.Code != LeaseErrorCode.AlreadyHeld)
         {
            return ValueTask.FromResult(firstResult);
         }

         return AcquireWaitLoopAsync(resource, mode, maxConcurrency, resolvedTtl, resolvedTimeout, options, flowMap, ct);
      }

      return AcquireFromPendingFirstAttemptAsync(firstAttempt, resource, mode, maxConcurrency, resolvedTtl, resolvedTimeout, options, flowMap, ct);
   }

   private async ValueTask<Result<IMultiLeaseHandle, LeaseError>> AcquireAllCoreAsync(
      IReadOnlyList<LeaseResource> resources,
      TimeSpan resolvedTtl,
      TimeSpan resolvedTimeout,
      LeaseAcquireOptions options,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap,
      CancellationToken ct)
   {
      var seen = new HashSet<LeaseResource>(resources.Count);
      var distinct = new List<LeaseResource>(resources.Count);

      for (var i = 0; i < resources.Count; i++)
      {
         var item = resources[i];

         if (seen.Add(item))
         {
            distinct.Add(item);
         }
      }

      distinct.Sort();

      var infinite = resolvedTimeout == Timeout.InfiniteTimeSpan;
      var deadlineTicks = infinite
         ? long.MaxValue
         : AddTicksSaturating(_timeProvider.GetUtcNow().UtcTicks, resolvedTimeout.Ticks);

      var acquired = new List<ILeaseHandle>(distinct.Count);

      try
      {
         for (var i = 0; i < distinct.Count; i++)
         {
            if (TryFindLostHandle(acquired, out var lostResource))
            {
               await ReleaseAllQuietlyAsync(acquired).ConfigureAwait(false);
               return new(LeaseError.LeaseLost(lostResource));
            }

            TimeSpan stepTimeout;

            if (infinite)
            {
               stepTimeout = Timeout.InfiniteTimeSpan;
            }
            else
            {
               var remainingTicks = deadlineTicks - _timeProvider.GetUtcNow().UtcTicks;

               if (remainingTicks <= 0)
               {
                  await ReleaseAllQuietlyAsync(acquired).ConfigureAwait(false);
                  return new(LeaseError.Timeout(distinct[i]));
               }

               stepTimeout = TimeSpan.FromTicks(remainingTicks);
            }

            CancellationTokenSource? linkedLossCts = null;
            var stepToken = ct;

            if (acquired.Count > 0)
            {
               var tokens = new CancellationToken[acquired.Count + 1];
               tokens[0] = ct;

               for (var j = 0; j < acquired.Count; j++)
               {
                  tokens[j + 1] = acquired[j].LostToken;
               }

               linkedLossCts = CancellationTokenSource.CreateLinkedTokenSource(tokens);
               stepToken = linkedLossCts.Token;
            }

            try
            {
               Result<ILeaseHandle, LeaseError> result;

               if (flowMap is not null && TryReenter(flowMap, distinct[i], LeaseMode.Exclusive, out var reentrant))
               {
                  result = new(reentrant!);
               }
               else
               {
                  result = await AcquireWithFlowMapAsync(
                     distinct[i],
                     LeaseMode.Exclusive,
                     1,
                     resolvedTtl,
                     stepTimeout,
                     options,
                     flowMap,
                     stepToken).ConfigureAwait(false);
               }

               if (result.Failed)
               {
                  await ReleaseAllQuietlyAsync(acquired).ConfigureAwait(false);
                  return new(result.Error);
               }

               acquired.Add(result.Success);

               if (TryFindLostHandle(acquired, out var lostAfterStep))
               {
                  await ReleaseAllQuietlyAsync(acquired).ConfigureAwait(false);
                  return new(LeaseError.LeaseLost(lostAfterStep));
               }
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
               var lostRes = TryFindLostHandle(acquired, out var foundLost) ? foundLost : distinct[i];
               await ReleaseAllQuietlyAsync(acquired).ConfigureAwait(false);
               return new(LeaseError.LeaseLost(lostRes));
            }
            finally
            {
               linkedLossCts?.Dispose();
            }
         }

         return new(new MultiLeaseHandle([.. acquired]));
      }
      catch
      {
         await ReleaseAllQuietlyAsync(acquired).ConfigureAwait(false);
         throw;
      }
   }

   private ValueTask<Result<ILeaseHandle, LeaseError>> TryAcquireWithFlowMapAsync(
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      TimeSpan resolvedTtl,
      LeaseAcquireOptions options,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap,
      CancellationToken ct)
   {
      var autoRenew = options.AutoRenew ?? _options.AutoRenew;
      var leaseId = NextLeaseId();
      var request = new LeaseAcquireRequest(resource, mode, _options.OwnerId, leaseId, resolvedTtl, maxConcurrency, options.Metadata);

      var task = _store.TryAcquireAsync(request, ct);

      if (task.IsCompletedSuccessfully)
      {
         return ValueTask.FromResult(FinalizeTryAcquire(task.Result, resource, mode, resolvedTtl, autoRenew, flowMap));
      }

      return AwaitTryAcquireAsync(task, resource, mode, resolvedTtl, autoRenew, flowMap);
   }

   private async ValueTask<Result<ILeaseHandle, LeaseError>> AcquireFromPendingFirstAttemptAsync(
      ValueTask<Result<ILeaseHandle, LeaseError>> firstAttemptTask,
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      TimeSpan resolvedTtl,
      TimeSpan resolvedTimeout,
      LeaseAcquireOptions options,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap,
      CancellationToken ct)
   {
      var firstAttempt = await firstAttemptTask.ConfigureAwait(false);

      if (firstAttempt.IsSuccess || firstAttempt.Error.Code != LeaseErrorCode.AlreadyHeld)
      {
         return firstAttempt;
      }

      return await AcquireWaitLoopAsync(resource, mode, maxConcurrency, resolvedTtl, resolvedTimeout, options, flowMap, ct).ConfigureAwait(false);
   }

   private async ValueTask<Result<ILeaseHandle, LeaseError>> AcquireWaitLoopAsync(
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      TimeSpan resolvedTtl,
      TimeSpan acquireTimeout,
      LeaseAcquireOptions options,
      ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry>? flowMap,
      CancellationToken ct)
   {
      var startTimestamp = _timeProvider.GetTimestamp();

      if (acquireTimeout == TimeSpan.Zero)
      {
         LeaseMetrics.RecordContention(resource.Kind.ToFastString(), timedOut: true);
         EmitEvent(LeaseEventKind.TimedOut, resource, mode, FencingToken.Zero, TimeSpan.Zero, LeaseErrorCode.Timeout);
         return new(LeaseError.Timeout(resource));
      }

      var infinite = acquireTimeout == Timeout.InfiniteTimeSpan;
      var deadlineTicks = infinite
         ? long.MaxValue
         : AddTicksSaturating(_timeProvider.GetUtcNow().UtcTicks, acquireTimeout.Ticks);
      var pollDelayMs = Math.Max(1.0, _options.PollingInterval.TotalMilliseconds);
      var maxPollMs = Math.Max(pollDelayMs, _options.MaxPollingInterval.TotalMilliseconds);

      while (true)
      {
         ct.ThrowIfCancellationRequested();

         TimeSpan remaining;

         if (infinite)
         {
            remaining = TimeSpan.FromMilliseconds(maxPollMs);
         }
         else
         {
            var remainingTicks = deadlineTicks - _timeProvider.GetUtcNow().UtcTicks;

            if (remainingTicks <= 0)
            {
               var elapsed = _timeProvider.GetElapsedTime(startTimestamp);
               LeaseMetrics.RecordContention(resource.Kind.ToFastString(), timedOut: true);
               EmitEvent(LeaseEventKind.TimedOut, resource, mode, FencingToken.Zero, elapsed, LeaseErrorCode.Timeout);
               return new(LeaseError.Timeout(resource));
            }

            remaining = TimeSpan.FromTicks(remainingTicks);
         }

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

         var attempt = await TryAcquireWithFlowMapAsync(resource, mode, maxConcurrency, resolvedTtl, options, flowMap, ct).ConfigureAwait(false);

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
      if (map.TryGetValue(resource, out var entry))
      {
         while (true)
         {
            var currentCount = Volatile.Read(ref entry.ReferenceCount);

            if (currentCount <= 0 || entry.RootHandle.IsLost)
            {
               break;
            }

            var compatible = entry.RootHandle.Mode == LeaseMode.Exclusive
               || (entry.RootHandle.Mode == LeaseMode.Read && requestedMode == LeaseMode.Read);

            if (!compatible)
            {
               break;
            }

            if (Interlocked.CompareExchange(ref entry.ReferenceCount, currentCount + 1, currentCount) == currentCount)
            {
               if (entry.RootHandle.IsLost)
               {
                  Interlocked.Decrement(ref entry.ReferenceCount);
                  break;
               }

               EmitEvent(LeaseEventKind.Reentered, resource, entry.RootHandle.Mode, entry.RootHandle.FencingToken, TimeSpan.Zero, null);
               handle = new ReentrantLeaseHandle(entry, RemoveReentrantEntry);
               return true;
            }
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

      if (flowMap is null || mode == LeaseMode.Semaphore)
      {
         return new(rootHandle);
      }

      var entry = new ReentrantLeaseEntry
      {
         RootHandle = rootHandle,
         FlowMap = flowMap,
         ReferenceCount = 1
      };

      if (!flowMap.TryAdd(resource, entry))
      {
         return new(rootHandle);
      }

      return new(new ReentrantLeaseHandle(entry, RemoveReentrantEntry));
   }

   private VoidResult<LeaseError> ValidateRequestedTtl(TimeSpan? requested, out TimeSpan resolved)
   {
      resolved = requested ?? _options.DefaultTtl;
      return LeaseValidation.ValidateTtl(resolved);
   }

   private VoidResult<LeaseError> ValidateRequestedTimeout(TimeSpan? requested, out TimeSpan resolved)
   {
      resolved = requested ?? _options.DefaultAcquireTimeout;

      if (resolved < TimeSpan.Zero && resolved != Timeout.InfiniteTimeSpan)
      {
         return new(LeaseError.InvalidOptions("Lease acquire timeout must be non-negative or Timeout.InfiniteTimeSpan."));
      }

      return new();
   }

   private static bool TryFindLostHandle(List<ILeaseHandle> handles, out LeaseResource resource)
   {
      for (var i = 0; i < handles.Count; i++)
      {
         if (handles[i].IsLost)
         {
            resource = handles[i].Resource;
            return true;
         }
      }

      resource = default;
      return false;
   }

   private static string NextLeaseId()
      => RandomNumberGenerator.GetHexString(32, lowercase: true);

   private static long AddTicksSaturating(long nowTicks, long deltaTicks)
   {
      var maxTicks = DateTimeOffset.MaxValue.UtcTicks;
      return deltaTicks >= maxTicks - nowTicks ? maxTicks : nowTicks + deltaTicks;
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
            // ignored
         }
      }
   }
}
