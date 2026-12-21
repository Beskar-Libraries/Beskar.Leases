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
   private readonly AsyncLocal<ReentrantFlowScope?> _reentrantFlow = new();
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

      ReentrantFlowScope? flowScope = null;

      if (options.AllowReentry && mode != LeaseMode.Semaphore)
      {
         var currentScope = _reentrantFlow.Value;

         if (TryReenter(currentScope, resource, mode, out var reentrantHandle))
         {
            return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(reentrantHandle!));
         }

         flowScope = CreateChildFlowScope(ownedCapacity: 1);
      }

      return TryAcquireWithFlowScopeAsync(resource, mode, maxConcurrency, resolvedTtl, options, flowScope, slotIndex: 0, ct);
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

      ReentrantFlowScope? flowScope = null;

      if (options.AllowReentry && mode != LeaseMode.Semaphore)
      {
         var currentScope = _reentrantFlow.Value;

         if (TryReenter(currentScope, resource, mode, out var reentrantHandle))
         {
            return ValueTask.FromResult<Result<ILeaseHandle, LeaseError>>(new(reentrantHandle!));
         }

         flowScope = CreateChildFlowScope(ownedCapacity: 1);
      }

      return AcquireWithFlowScopeAsync(resource, mode, maxConcurrency, resolvedTtl, resolvedTimeout, options, flowScope, slotIndex: 0, ct);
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

      var flowScope = options.AllowReentry ? CreateChildFlowScope(ownedCapacity: resources.Count) : null;
      return AcquireAllCoreAsync(resources, resolvedTtl, resolvedTimeout, options, flowScope, ct);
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

   private ValueTask<Result<ILeaseHandle, LeaseError>> AcquireWithFlowScopeAsync(
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      TimeSpan resolvedTtl,
      TimeSpan resolvedTimeout,
      LeaseAcquireOptions options,
      ReentrantFlowScope? flowScope,
      int slotIndex,
      CancellationToken ct)
   {
      var firstAttempt = TryAcquireWithFlowScopeAsync(resource, mode, maxConcurrency, resolvedTtl, options, flowScope, slotIndex, ct);

      if (firstAttempt.IsCompletedSuccessfully)
      {
         var firstResult = firstAttempt.Result;

         if (firstResult.IsSuccess || firstResult.Error.Code != LeaseErrorCode.AlreadyHeld)
         {
            return ValueTask.FromResult(firstResult);
         }

         return AcquireWaitLoopAsync(resource, mode, maxConcurrency, resolvedTtl, resolvedTimeout, options, flowScope, slotIndex, ct);
      }

      return AcquireFromPendingFirstAttemptAsync(firstAttempt, resource, mode, maxConcurrency, resolvedTtl, resolvedTimeout, options, flowScope, slotIndex, ct);
   }

   private async ValueTask<Result<IMultiLeaseHandle, LeaseError>> AcquireAllCoreAsync(
      IReadOnlyList<LeaseResource> resources,
      TimeSpan resolvedTtl,
      TimeSpan resolvedTimeout,
      LeaseAcquireOptions options,
      ReentrantFlowScope? flowScope,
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
      var nextSlot = 0;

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

               if (flowScope is not null && TryReenter(flowScope, distinct[i], LeaseMode.Exclusive, out var reentrant))
               {
                  result = new(reentrant!);
               }
               else
               {
                  var assignedSlot = nextSlot;
                  result = await AcquireWithFlowScopeAsync(
                     distinct[i],
                     LeaseMode.Exclusive,
                     1,
                     resolvedTtl,
                     stepTimeout,
                     options,
                     flowScope,
                     assignedSlot,
                     stepToken).ConfigureAwait(false);

                  if (result.IsSuccess && flowScope is not null)
                  {
                     nextSlot++;
                  }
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

   private ValueTask<Result<ILeaseHandle, LeaseError>> TryAcquireWithFlowScopeAsync(
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      TimeSpan resolvedTtl,
      LeaseAcquireOptions options,
      ReentrantFlowScope? flowScope,
      int slotIndex,
      CancellationToken ct)
   {
      ct.ThrowIfCancellationRequested();

      var autoRenew = options.AutoRenew ?? _options.AutoRenew;
      var leaseId = NextLeaseId();
      var acquireStartClockTicks = LeaseHandle.CaptureLocalClockTicks(_timeProvider);
      var request = new LeaseAcquireRequest(resource, mode, _options.OwnerId, leaseId, resolvedTtl, maxConcurrency, options.Metadata);

      var task = _store.TryAcquireAsync(request, ct);

      if (task.IsCompletedSuccessfully)
      {
         return ValueTask.FromResult(FinalizeTryAcquire(task.Result, resource, mode, resolvedTtl, autoRenew, acquireStartClockTicks, flowScope, slotIndex));
      }

      return AwaitTryAcquireAsync(task, resource, leaseId, mode, resolvedTtl, autoRenew, acquireStartClockTicks, flowScope, slotIndex);
   }

   private async ValueTask<Result<ILeaseHandle, LeaseError>> AcquireFromPendingFirstAttemptAsync(
      ValueTask<Result<ILeaseHandle, LeaseError>> firstAttemptTask,
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      TimeSpan resolvedTtl,
      TimeSpan resolvedTimeout,
      LeaseAcquireOptions options,
      ReentrantFlowScope? flowScope,
      int slotIndex,
      CancellationToken ct)
   {
      var firstAttempt = await firstAttemptTask.ConfigureAwait(false);

      if (firstAttempt.IsSuccess || firstAttempt.Error.Code != LeaseErrorCode.AlreadyHeld)
      {
         return firstAttempt;
      }

      return await AcquireWaitLoopAsync(resource, mode, maxConcurrency, resolvedTtl, resolvedTimeout, options, flowScope, slotIndex, ct).ConfigureAwait(false);
   }

   private async ValueTask<Result<ILeaseHandle, LeaseError>> AcquireWaitLoopAsync(
      LeaseResource resource,
      LeaseMode mode,
      int maxConcurrency,
      TimeSpan resolvedTtl,
      TimeSpan acquireTimeout,
      LeaseAcquireOptions options,
      ReentrantFlowScope? flowScope,
      int slotIndex,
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
      var useMonotonic = ReferenceEquals(_timeProvider, TimeProvider.System);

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
            var beforeWait = LeaseHandle.CaptureLocalClockTicks(_timeProvider);
            var signaled = false;

            try
            {
               signaled = await waitable.WaitForReleaseAsync(resource, storeWait, mode, ct).ConfigureAwait(false);
            }
            catch (Exception) when (!ct.IsCancellationRequested)
            {
               signaled = false;
            }

            if (!signaled && DidReturnImmediatelyWithoutWaiting(beforeWait, storeWait, useMonotonic))
            {
               var fallbackMs = Math.Min(remaining.TotalMilliseconds, pollDelayMs);

               if (fallbackMs > 0)
               {
                  await Task.Delay(TimeSpan.FromMilliseconds(fallbackMs), _timeProvider, ct).ConfigureAwait(false);
               }

               pollDelayMs = Math.Min(maxPollMs, pollDelayMs * 1.5);
            }
         }
         else if (_notificationBus is not NullLeaseNotificationBus)
         {
            var busWait = TimeSpan.FromMilliseconds(Math.Min(remaining.TotalMilliseconds, maxPollMs));
            var beforeWait = LeaseHandle.CaptureLocalClockTicks(_timeProvider);
            var signaled = false;

            try
            {
               signaled = await _notificationBus.WaitForReleaseAsync(resource, busWait, ct).ConfigureAwait(false);
            }
            catch (Exception) when (!ct.IsCancellationRequested)
            {
               signaled = false;
            }

            if (!signaled && DidReturnImmediatelyWithoutWaiting(beforeWait, busWait, useMonotonic))
            {
               var fallbackMs = Math.Min(remaining.TotalMilliseconds, pollDelayMs);

               if (fallbackMs > 0)
               {
                  await Task.Delay(TimeSpan.FromMilliseconds(fallbackMs), _timeProvider, ct).ConfigureAwait(false);
               }

               pollDelayMs = Math.Min(maxPollMs, pollDelayMs * 1.5);
            }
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

         var attempt = await TryAcquireWithFlowScopeAsync(resource, mode, maxConcurrency, resolvedTtl, options, flowScope, slotIndex, ct).ConfigureAwait(false);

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

   private bool DidReturnImmediatelyWithoutWaiting(long beforeWaitClockTicks, TimeSpan requestedWait, bool useMonotonic)
   {
      if (requestedWait <= TimeSpan.Zero)
      {
         return false;
      }

      var elapsedTicks = useMonotonic
         ? _timeProvider.GetElapsedTime(beforeWaitClockTicks).Ticks
         : _timeProvider.GetUtcNow().UtcTicks - beforeWaitClockTicks;

      var minExpectedTicks = Math.Min(TimeSpan.TicksPerMillisecond, requestedWait.Ticks);
      return elapsedTicks < minExpectedTicks;
   }

   private void Unsubscribe(ILeaseObserver observer)
   {
      lock (_observerGate)
      {
         _observers.Remove(observer);
         _observerSnapshot = [.. _observers];
      }
   }

   private ReentrantFlowScope CreateChildFlowScope(int ownedCapacity)
   {
      var parent = _reentrantFlow.Value;
      ReentrantLeaseEntry[] inherited;

      if (parent is null)
      {
         inherited = [];
      }
      else
      {
         List<ReentrantLeaseEntry>? live = null;

         for (var i = 0; i < parent.OwnedEntries.Length; i++)
         {
            var entry = Volatile.Read(ref parent.OwnedEntries[i]);

            if (entry is not null && Volatile.Read(ref entry.ReferenceCount) > 0 && !entry.RootHandle.IsLost)
            {
               live ??= [];
               live.Add(entry);
            }
         }

         for (var i = 0; i < parent.Inherited.Length; i++)
         {
            var entry = parent.Inherited[i];

            if (Volatile.Read(ref entry.ReferenceCount) > 0
               && !entry.RootHandle.IsLost
               && (live is null || !ContainsResource(live, entry.RootHandle.Resource)))
            {
               live ??= [];
               live.Add(entry);
            }
         }

         inherited = live is null ? [] : [.. live];
      }

      var child = new ReentrantFlowScope(inherited, ownedCapacity);
      _reentrantFlow.Value = child;
      return child;
   }

   private bool TryReenter(
      ReentrantFlowScope? scope,
      LeaseResource resource,
      LeaseMode requestedMode,
      out ILeaseHandle? handle)
   {
      if (scope is null || requestedMode == LeaseMode.Semaphore)
      {
         handle = null;
         return false;
      }

      var entry = FindLiveEntry(scope, resource);

      if (entry is not null)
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
                  if (Interlocked.Decrement(ref entry.ReferenceCount) == 0)
                  {
                     entry.Detach();
                     _ = DisposeHandleQuietlyAsync(entry.RootHandle);
                  }

                  break;
               }

               EmitEvent(LeaseEventKind.Reentered, resource, entry.RootHandle.Mode, entry.RootHandle.FencingToken, TimeSpan.Zero, null);
               handle = new ReentrantLeaseHandle(entry);
               return true;
            }
         }
      }

      handle = null;
      return false;
   }

   private static ReentrantLeaseEntry? FindLiveEntry(ReentrantFlowScope scope, LeaseResource resource)
   {
      for (var i = scope.OwnedEntries.Length - 1; i >= 0; i--)
      {
         var candidate = Volatile.Read(ref scope.OwnedEntries[i]);

         if (candidate is not null
            && candidate.RootHandle.Resource == resource
            && Volatile.Read(ref candidate.ReferenceCount) > 0
            && !candidate.RootHandle.IsLost)
         {
            return candidate;
         }
      }

      for (var i = 0; i < scope.Inherited.Length; i++)
      {
         var candidate = scope.Inherited[i];

         if (candidate.RootHandle.Resource == resource
            && Volatile.Read(ref candidate.ReferenceCount) > 0
            && !candidate.RootHandle.IsLost)
         {
            return candidate;
         }
      }

      return null;
   }

   private static bool ContainsResource(List<ReentrantLeaseEntry> entries, LeaseResource resource)
   {
      for (var i = 0; i < entries.Count; i++)
      {
         if (entries[i].RootHandle.Resource == resource)
         {
            return true;
         }
      }

      return false;
   }

   private static async Task DisposeHandleQuietlyAsync(ILeaseHandle handle)
   {
      try
      {
         await handle.DisposeAsync().ConfigureAwait(false);
      }
      catch
      {
         // ignored
      }
   }

   private async ValueTask<Result<ILeaseHandle, LeaseError>> AwaitTryAcquireAsync(
      ValueTask<Result<LeaseGrant, LeaseError>> pending,
      LeaseResource resource,
      string leaseId,
      LeaseMode mode,
      TimeSpan ttl,
      bool autoRenew,
      long acquireStartClockTicks,
      ReentrantFlowScope? flowScope,
      int slotIndex)
   {
      Result<LeaseGrant, LeaseError> result;

      try
      {
         result = await pending.ConfigureAwait(false);
      }
      catch (OperationCanceledException)
      {
         await CompensateUncertainAcquireAsync(resource, leaseId).ConfigureAwait(false);
         throw;
      }

      return FinalizeTryAcquire(result, resource, mode, ttl, autoRenew, acquireStartClockTicks, flowScope, slotIndex);
   }

   private async ValueTask CompensateUncertainAcquireAsync(LeaseResource resource, string leaseId)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      using var cleanupCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));

      try
      {
         var revoked = await _store.ForceRevokeAsync(resource, leaseId, cleanupCts.Token).ConfigureAwait(false);

         if (revoked.IsSuccess && revoked.Success > 0)
         {
            await _notificationBus.PublishReleasedAsync(resource, CancellationToken.None).ConfigureAwait(false);
         }
      }
      catch
      {
         // ignored
      }
   }

   private Result<ILeaseHandle, LeaseError> FinalizeTryAcquire(
      Result<LeaseGrant, LeaseError> grantResult,
      LeaseResource resource,
      LeaseMode mode,
      TimeSpan ttl,
      bool autoRenew,
      long acquireStartClockTicks,
      ReentrantFlowScope? flowScope,
      int slotIndex)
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
         acquireStartClockTicks,
         _store,
         _notificationBus,
         _timeProvider,
         EmitEvent);

      if (flowScope is null || mode == LeaseMode.Semaphore || slotIndex >= flowScope.OwnedEntries.Length)
      {
         return new(rootHandle);
      }

      var entry = new ReentrantLeaseEntry
      {
         RootHandle = rootHandle,
         Scope = flowScope,
         SlotIndex = slotIndex,
         ReferenceCount = 1
      };

      Volatile.Write(ref flowScope.OwnedEntries[slotIndex], entry);
      return new(new ReentrantLeaseHandle(entry));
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
