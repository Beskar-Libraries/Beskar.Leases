using System.Numerics;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Buffers;
using Beskar.Memory.Owners;
using Beskar.Memory.Results;
using Beskar.Memory.Writers;

namespace Beskar.Leases.Storage;

/// <summary>
/// CPU-sharded, single-binary <see cref="IWaitableLeaseStore"/> supporting exclusive locks,
/// writer-fair reader-writer leases with upgrade/downgrade, counting semaphores, strictly monotonic
/// per-resource fencing tokens, zero-polling waiter wakeups, bounded resource capacity,
/// bulk owner eviction, deterministic <see cref="TimeProvider"/> TTLs, and atomic binary snapshot persistence.
/// </summary>
public sealed class InMemoryLeaseStore : IWaitableLeaseStore
{
   private const uint SnapshotMagic = 0x534C5342u;
   private const byte SnapshotVersionV1 = 1;
   private const byte SnapshotVersion = 2;

   private const int MinEncodedResourceEntryBytes = 21;
   private const int MinEncodedHolderEntryBytes = 41;
   private const int MaxInitialListCapacity = 1024;

   private readonly InMemoryLeaseShard[] _shards;
   private readonly int _shardMask;
   private readonly int _maxTrackedResources;
   private readonly TimeProvider _timeProvider;
   private readonly bool _trackPendingWriters;
   private int _trackedResourceCount;
   private int _disposed;

   /// <summary>Initializes a new <see cref="InMemoryLeaseStore"/>.</summary>
   public InMemoryLeaseStore(
      InMemoryLeaseStoreOptions? options = null,
      TimeProvider? timeProvider = null)
      : this(options, timeProvider, trackPendingWriters: true)
   {
   }

   internal InMemoryLeaseStore(
      InMemoryLeaseStoreOptions? options,
      TimeProvider? timeProvider,
      bool trackPendingWriters)
   {
      var resolved = options ?? new InMemoryLeaseStoreOptions();
      var clamped = Math.Clamp(resolved.ShardCount, 1, 128);
      var shardCount = (int)BitOperations.RoundUpToPowerOf2((uint)clamped);

      _shards = new InMemoryLeaseShard[shardCount];

      for (var i = 0; i < shardCount; i++)
      {
         _shards[i] = new InMemoryLeaseShard();
      }

      _shardMask = shardCount - 1;
      _maxTrackedResources = Math.Max(0, resolved.MaxTrackedResources);
      _timeProvider = timeProvider ?? TimeProvider.System;
      _trackPendingWriters = trackPendingWriters;
   }

   /// <summary>Gets the current number of distinct resources tracked across all shards.</summary>
   public int TrackedResourceCount => Volatile.Read(ref _trackedResourceCount);

   /// <summary>Gets the current number of active non-expired lease holders across all shards.</summary>
   public int ActiveHolderCount
   {
      get
      {
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var total = 0;

         for (var i = 0; i < _shards.Length; i++)
         {
            var shard = _shards[i];

            lock (shard.Gate)
            {
               foreach (var state in shard.Resources.Values)
               {
                  for (var j = 0; j < state.Holders.Count; j++)
                  {
                     if (nowTicks < state.Holders[j].ExpiresAtUtcTicks)
                     {
                        total++;
                     }
                  }
               }
            }
         }

         return total;
      }
   }

   /// <inheritdoc />
   public ValueTask<Result<LeaseGrant, LeaseError>> TryAcquireAsync(
      LeaseAcquireRequest request,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();
      return ValueTask.FromResult(TryAcquire(request));
   }

   /// <summary>Synchronous allocation-free fast path for <see cref="TryAcquireAsync"/>.</summary>
   public Result<LeaseGrant, LeaseError> TryAcquire(LeaseAcquireRequest request)
      => TryAcquireAt(request, _timeProvider.GetUtcNow().UtcTicks);

   /// <summary>Deterministic timestamp overload used by replicated state machines (such as Raft) to prevent follower clock skew.</summary>
   public Result<LeaseGrant, LeaseError> TryAcquireAt(LeaseAcquireRequest request, long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         return new(LeaseError.CorruptedData("Timestamp ticks are outside valid UTC bounds."));
      }

      var validation = LeaseValidation.ValidateAcquireParameters(
         request.Resource,
         request.Mode,
         request.OwnerId,
         request.LeaseId,
         request.Ttl,
         request.MaxConcurrency,
         request.Metadata);

      if (validation.Failed)
      {
         return new(validation.Error);
      }

      var shard = GetShard(request.Resource);
      var effectiveMax = request.Mode == LeaseMode.Semaphore ? request.MaxConcurrency : 1;
      var expiresAtTicks = AddTicksSaturating(nowUtcTicks, request.Ttl.Ticks);

      if (_maxTrackedResources > 0 && Volatile.Read(ref _trackedResourceCount) >= _maxTrackedResources)
      {
         ReclaimIdleResourcesAcrossShards(nowUtcTicks);
      }

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(request.Resource, out var state))
         {
            if (_maxTrackedResources > 0 && Volatile.Read(ref _trackedResourceCount) >= _maxTrackedResources)
            {
               ReclaimIdleResourcesInShardLocked(shard, nowUtcTicks);
            }

            if (_maxTrackedResources > 0 && Volatile.Read(ref _trackedResourceCount) >= _maxTrackedResources)
            {
               return new(LeaseError.StoreUnavailable("In-memory lease store reached MaxTrackedResources capacity."));
            }

            state = new InMemoryResourceState
            {
               LastFencingToken = shard.EvictedFencingFloor
            };

            shard.Resources[request.Resource] = state;
            Interlocked.Increment(ref _trackedResourceCount);
         }

         PruneExpiredLocked(state, nowUtcTicks);

         if (HasActiveLeaseIdLocked(state, request.LeaseId))
         {
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         if (!CanAcquireLocked(state, request.Mode, effectiveMax))
         {
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         if (state.LastFencingToken == ulong.MaxValue)
         {
            return new(LeaseError.StoreUnavailable("Fencing token counter reached maximum 64-bit value."));
         }

         var token = new FencingToken(++state.LastFencingToken);
         var holder = new InMemoryLeaseHolder
         {
            OwnerId = request.OwnerId,
            LeaseId = request.LeaseId,
            Mode = request.Mode,
            FencingToken = token,
            AcquiredAtUtcTicks = nowUtcTicks,
            ExpiresAtUtcTicks = expiresAtTicks,
            MaxConcurrency = effectiveMax,
            Metadata = request.Metadata
         };

         state.Holders.Add(holder);

         return new(new LeaseGrant(
            request.Resource,
            request.Mode,
            request.OwnerId,
            request.LeaseId,
            token,
            new DateTimeOffset(nowUtcTicks, TimeSpan.Zero),
            new DateTimeOffset(expiresAtTicks, TimeSpan.Zero),
            state.Holders.Count,
            effectiveMax));
      }
   }

   internal bool TryGetActiveGrant(
      LeaseResource resource,
      string leaseId,
      string ownerId,
      LeaseMode mode,
      long nowUtcTicks,
      out LeaseGrant grant)
   {
      if (Volatile.Read(ref _disposed) != 0 || !LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         grant = default;
         return false;
      }

      var shard = GetShard(resource);

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(resource, out var state))
         {
            grant = default;
            return false;
         }

         PruneExpiredLocked(state, nowUtcTicks);

         for (var i = 0; i < state.Holders.Count; i++)
         {
            var holder = state.Holders[i];

            if (string.Equals(holder.LeaseId, leaseId, StringComparison.Ordinal)
               && string.Equals(holder.OwnerId, ownerId, StringComparison.Ordinal)
               && holder.Mode == mode)
            {
               grant = new LeaseGrant(
                  resource,
                  holder.Mode,
                  holder.OwnerId,
                  holder.LeaseId,
                  holder.FencingToken,
                  new DateTimeOffset(holder.AcquiredAtUtcTicks, TimeSpan.Zero),
                  new DateTimeOffset(holder.ExpiresAtUtcTicks, TimeSpan.Zero),
                  state.Holders.Count,
                  holder.MaxConcurrency);

               return true;
            }
         }
      }

      grant = default;
      return false;
   }

   /// <inheritdoc />
   public ValueTask<Result<DateTimeOffset, LeaseError>> RenewAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();
      return ValueTask.FromResult(RenewAt(resource, leaseId, fencingToken, ttl, _timeProvider.GetUtcNow().UtcTicks));
   }

   /// <summary>Synchronous deterministic timestamp renewal overload.</summary>
   public Result<DateTimeOffset, LeaseError> RenewAt(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         return new(LeaseError.CorruptedData("Timestamp ticks are outside valid UTC bounds."));
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      var shard = GetShard(resource);

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(resource, out var state))
         {
            return new(LeaseError.LeaseLost(resource));
         }

         PruneExpiredLocked(state, nowUtcTicks);

         for (var i = 0; i < state.Holders.Count; i++)
         {
            var holder = state.Holders[i];

            if (string.Equals(holder.LeaseId, leaseId, StringComparison.Ordinal) && holder.FencingToken == fencingToken)
            {
               var newExpires = AddTicksSaturating(nowUtcTicks, ttl.Ticks);
               holder.ExpiresAtUtcTicks = newExpires;
               state.Holders[i] = holder;
               return new(new DateTimeOffset(newExpires, TimeSpan.Zero));
            }
         }

         return new(LeaseError.LeaseLost(resource));
      }
   }

   /// <inheritdoc />
   public ValueTask<VoidResult<LeaseError>> ReleaseAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();
      return ValueTask.FromResult(Release(resource, leaseId, fencingToken));
   }

   /// <summary>Synchronous allocation-free fast path for releasing a lease holder and waking waiting callers.</summary>
   public VoidResult<LeaseError> Release(LeaseResource resource, string leaseId, FencingToken fencingToken)
      => ReleaseAt(resource, leaseId, fencingToken, _timeProvider.GetUtcNow().UtcTicks);

   /// <summary>Deterministic timestamp release overload rejecting holders that already expired.</summary>
   public VoidResult<LeaseError> ReleaseAt(LeaseResource resource, string leaseId, FencingToken fencingToken, long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         return new(LeaseError.CorruptedData("Timestamp ticks are outside valid UTC bounds."));
      }

      var shard = GetShard(resource);
      TaskCompletionSource<bool>? signal = null;
      var removed = false;

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(resource, out var state))
         {
            return new(LeaseError.LeaseLost(resource));
         }

         var beforePrune = state.Holders.Count;
         PruneExpiredLocked(state, nowUtcTicks);
         var prunedAny = state.Holders.Count < beforePrune;

         for (var i = 0; i < state.Holders.Count; i++)
         {
            var holder = state.Holders[i];

            if (string.Equals(holder.LeaseId, leaseId, StringComparison.Ordinal) && holder.FencingToken == fencingToken)
            {
               state.Holders.RemoveAt(i);
               removed = true;
               break;
            }
         }

         if (removed || prunedAny)
         {
            signal = state.ReleaseSignal;
            state.ReleaseSignal = null;
         }
      }

      signal?.TrySetResult(true);
      return removed ? new() : new(LeaseError.LeaseLost(resource));
   }

   /// <inheritdoc />
   public ValueTask<Result<LeaseGrant, LeaseError>> UpgradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();
      return ValueTask.FromResult(UpgradeAt(resource, leaseId, fencingToken, ttl, _timeProvider.GetUtcNow().UtcTicks));
   }

   /// <summary>Synchronous deterministic timestamp overload upgrading a sole reader lease to exclusive.</summary>
   public Result<LeaseGrant, LeaseError> UpgradeAt(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         return new(LeaseError.CorruptedData("Timestamp ticks are outside valid UTC bounds."));
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      var shard = GetShard(resource);

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(resource, out var state))
         {
            return new(LeaseError.LeaseLost(resource));
         }

         PruneExpiredLocked(state, nowUtcTicks);

         var holderIndex = FindHolderIndexLocked(state, leaseId, fencingToken);

         if (holderIndex < 0)
         {
            return new(LeaseError.LeaseLost(resource));
         }

         var holder = state.Holders[holderIndex];

         if (holder.Mode != LeaseMode.Read)
         {
            return new(LeaseError.InvalidModeTransition("Only active Read leases can be upgraded to Exclusive."));
         }

         if (state.Holders.Count > 1)
         {
            return new(LeaseError.UpgradeBlocked(resource));
         }

         if (state.LastFencingToken == ulong.MaxValue)
         {
            return new(LeaseError.StoreUnavailable("Fencing token counter reached maximum 64-bit value."));
         }

         var newToken = new FencingToken(++state.LastFencingToken);
         var newExpires = AddTicksSaturating(nowUtcTicks, ttl.Ticks);

         var upgraded = new InMemoryLeaseHolder
         {
            OwnerId = holder.OwnerId,
            LeaseId = holder.LeaseId,
            Mode = LeaseMode.Exclusive,
            FencingToken = newToken,
            AcquiredAtUtcTicks = holder.AcquiredAtUtcTicks,
            ExpiresAtUtcTicks = newExpires,
            MaxConcurrency = 1,
            Metadata = holder.Metadata
         };

         state.Holders[holderIndex] = upgraded;

         return new(new LeaseGrant(
            resource,
            LeaseMode.Exclusive,
            upgraded.OwnerId,
            upgraded.LeaseId,
            newToken,
            new DateTimeOffset(upgraded.AcquiredAtUtcTicks, TimeSpan.Zero),
            new DateTimeOffset(newExpires, TimeSpan.Zero),
            1,
            1));
      }
   }

   /// <inheritdoc />
   public ValueTask<Result<LeaseGrant, LeaseError>> DowngradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();
      return ValueTask.FromResult(DowngradeAt(resource, leaseId, fencingToken, ttl, _timeProvider.GetUtcNow().UtcTicks));
   }

   /// <summary>Synchronous deterministic timestamp overload downgrading an exclusive lease to shared read.</summary>
   public Result<LeaseGrant, LeaseError> DowngradeAt(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         return new(LeaseError.CorruptedData("Timestamp ticks are outside valid UTC bounds."));
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      var shard = GetShard(resource);
      TaskCompletionSource<bool>? signal = null;
      Result<LeaseGrant, LeaseError> result;

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(resource, out var state))
         {
            return new(LeaseError.LeaseLost(resource));
         }

         PruneExpiredLocked(state, nowUtcTicks);

         var holderIndex = FindHolderIndexLocked(state, leaseId, fencingToken);

         if (holderIndex < 0)
         {
            return new(LeaseError.LeaseLost(resource));
         }

         var holder = state.Holders[holderIndex];

         if (holder.Mode != LeaseMode.Exclusive)
         {
            return new(LeaseError.InvalidModeTransition("Only active Exclusive leases can be downgraded to Read."));
         }

         if (state.LastFencingToken == ulong.MaxValue)
         {
            return new(LeaseError.StoreUnavailable("Fencing token counter reached maximum 64-bit value."));
         }

         var newToken = new FencingToken(++state.LastFencingToken);
         var newExpires = AddTicksSaturating(nowUtcTicks, ttl.Ticks);

         var downgraded = new InMemoryLeaseHolder
         {
            OwnerId = holder.OwnerId,
            LeaseId = holder.LeaseId,
            Mode = LeaseMode.Read,
            FencingToken = newToken,
            AcquiredAtUtcTicks = holder.AcquiredAtUtcTicks,
            ExpiresAtUtcTicks = newExpires,
            MaxConcurrency = 1,
            Metadata = holder.Metadata
         };

         state.Holders[holderIndex] = downgraded;
         signal = state.ReleaseSignal;
         state.ReleaseSignal = null;

         result = new(new LeaseGrant(
            resource,
            LeaseMode.Read,
            downgraded.OwnerId,
            downgraded.LeaseId,
            newToken,
            new DateTimeOffset(downgraded.AcquiredAtUtcTicks, TimeSpan.Zero),
            new DateTimeOffset(newExpires, TimeSpan.Zero),
            state.Holders.Count,
            1));
      }

      signal?.TrySetResult(true);
      return result;
   }

   /// <inheritdoc />
   public ValueTask<Result<int, LeaseError>> ForceRevokeAsync(
      LeaseResource resource,
      string? leaseId = null,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();
      return ValueTask.FromResult(ForceRevoke(resource, leaseId));
   }

   /// <summary>Synchronous administrative break-glass revocation of one or all active holders on <paramref name="resource"/>.</summary>
   public Result<int, LeaseError> ForceRevoke(LeaseResource resource, string? leaseId = null)
      => ForceRevokeAt(resource, leaseId, _timeProvider.GetUtcNow().UtcTicks);

   /// <summary>Deterministic timestamp force-revoke overload excluding already-expired holders from the revoked count.</summary>
   public Result<int, LeaseError> ForceRevokeAt(LeaseResource resource, string? leaseId, long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         return new(LeaseError.CorruptedData("Timestamp ticks are outside valid UTC bounds."));
      }

      var shard = GetShard(resource);
      var removed = 0;
      TaskCompletionSource<bool>? signal = null;

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(resource, out var state))
         {
            return new(0);
         }

         var beforePrune = state.Holders.Count;
         PruneExpiredLocked(state, nowUtcTicks);
         var prunedAny = state.Holders.Count < beforePrune;

         if (string.IsNullOrEmpty(leaseId))
         {
            removed = state.Holders.Count;
            state.Holders.Clear();
         }
         else
         {
            for (var i = state.Holders.Count - 1; i >= 0; i--)
            {
               if (string.Equals(state.Holders[i].LeaseId, leaseId, StringComparison.Ordinal))
               {
                  state.Holders.RemoveAt(i);
                  removed++;
               }
            }
         }

         if (removed > 0 || prunedAny)
         {
            signal = state.ReleaseSignal;
            state.ReleaseSignal = null;
         }
      }

      signal?.TrySetResult(true);
      return new(removed);
   }

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseResource>, LeaseError>> RevokeByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();
      return ValueTask.FromResult(RevokeByOwner(ownerId));
   }

   /// <summary>Synchronous bulk owner eviction releasing all active leases owned by <paramref name="ownerId"/>.</summary>
   public Result<IReadOnlyList<LeaseResource>, LeaseError> RevokeByOwner(string ownerId)
      => RevokeByOwnerAt(ownerId, _timeProvider.GetUtcNow().UtcTicks);

   /// <summary>Deterministic timestamp bulk owner eviction excluding already-expired holders.</summary>
   public Result<IReadOnlyList<LeaseResource>, LeaseError> RevokeByOwnerAt(string ownerId, long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         return new(LeaseError.CorruptedData("Timestamp ticks are outside valid UTC bounds."));
      }

      var ownerValidation = LeaseValidation.ValidateOwnerId(ownerId);

      if (ownerValidation.Failed)
      {
         return new(ownerValidation.Error);
      }

      var affected = new List<LeaseResource>();
      List<TaskCompletionSource<bool>>? signals = null;

      for (var i = 0; i < _shards.Length; i++)
      {
         var shard = _shards[i];

         lock (shard.Gate)
         {
            foreach (var pair in shard.Resources)
            {
               var state = pair.Value;
               var beforePrune = state.Holders.Count;
               PruneExpiredLocked(state, nowUtcTicks);
               var prunedAny = state.Holders.Count < beforePrune;
               var removedAny = false;

               for (var j = state.Holders.Count - 1; j >= 0; j--)
               {
                  if (string.Equals(state.Holders[j].OwnerId, ownerId, StringComparison.Ordinal))
                  {
                     state.Holders.RemoveAt(j);
                     removedAny = true;
                  }
               }

               if (removedAny)
               {
                  affected.Add(pair.Key);
               }

               if ((removedAny || prunedAny) && state.ReleaseSignal is not null)
               {
                  signals ??= [];
                  signals.Add(state.ReleaseSignal);
                  state.ReleaseSignal = null;
               }
            }
         }
      }

      if (signals is not null)
      {
         for (var i = 0; i < signals.Count; i++)
         {
            signals[i].TrySetResult(true);
         }
      }

      return new(affected);
   }

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();

      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      var shard = GetShard(resource);
      var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(resource, out var state))
         {
            return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new([]));
         }

         PruneExpiredLocked(state, nowTicks);

         if (state.Holders.Count == 0)
         {
            return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new([]));
         }

         var list = new LeaseSnapshot[state.Holders.Count];

         for (var i = 0; i < state.Holders.Count; i++)
         {
            list[i] = ToSnapshot(resource, state.Holders[i]);
         }

         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(list));
      }
   }

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();

      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
      var results = new List<LeaseSnapshot>();

      for (var i = 0; i < _shards.Length; i++)
      {
         var shard = _shards[i];

         lock (shard.Gate)
         {
            foreach (var pair in shard.Resources)
            {
               if (kindFilter.HasValue && pair.Key.Kind != kindFilter.Value)
               {
                  continue;
               }

               if (!string.IsNullOrEmpty(scopePrefix) && !pair.Key.Scope.StartsWith(scopePrefix, StringComparison.Ordinal))
               {
                  continue;
               }

               PruneExpiredLocked(pair.Value, nowTicks);

               for (var j = 0; j < pair.Value.Holders.Count; j++)
               {
                  results.Add(ToSnapshot(pair.Key, pair.Value.Holders[j]));
               }
            }
         }
      }

      return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(results));
   }

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();

      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      var ownerValidation = LeaseValidation.ValidateOwnerId(ownerId);

      if (ownerValidation.Failed)
      {
         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(ownerValidation.Error));
      }

      var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
      var results = new List<LeaseSnapshot>();

      for (var i = 0; i < _shards.Length; i++)
      {
         var shard = _shards[i];

         lock (shard.Gate)
         {
            foreach (var pair in shard.Resources)
            {
               PruneExpiredLocked(pair.Value, nowTicks);

               for (var j = 0; j < pair.Value.Holders.Count; j++)
               {
                  if (string.Equals(pair.Value.Holders[j].OwnerId, ownerId, StringComparison.Ordinal))
                  {
                     results.Add(ToSnapshot(pair.Key, pair.Value.Holders[j]));
                  }
               }
            }
         }
      }

      return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(results));
   }

   /// <inheritdoc />
   public ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();
      return ValueTask.FromResult(PurgeExpiredAt(_timeProvider.GetUtcNow().UtcTicks));
   }

   /// <summary>Deterministic timestamp purge overload.</summary>
   public Result<int, LeaseError> PurgeExpiredAt(long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!LeaseValidation.IsValidUtcTicks(nowUtcTicks))
      {
         return new(LeaseError.CorruptedData("Timestamp ticks are outside valid UTC bounds."));
      }

      var removed = 0;
      List<TaskCompletionSource<bool>>? signals = null;

      for (var i = 0; i < _shards.Length; i++)
      {
         var shard = _shards[i];

         lock (shard.Gate)
         {
            List<LeaseResource>? toEvict = null;

            foreach (var pair in shard.Resources)
            {
               var state = pair.Value;
               var before = state.Holders.Count;
               PruneExpiredLocked(state, nowUtcTicks);
               var delta = before - state.Holders.Count;

               if (delta > 0)
               {
                  removed += delta;

                  if (state.ReleaseSignal is not null)
                  {
                     signals ??= [];
                     signals.Add(state.ReleaseSignal);
                     state.ReleaseSignal = null;
                  }
               }

               if (_maxTrackedResources > 0
                  && state.Holders.Count == 0
                  && state.PendingWriters == 0
                  && state.ReleaseSignal is null)
               {
                  toEvict ??= [];
                  toEvict.Add(pair.Key);
               }
            }

            if (toEvict is not null)
            {
               for (var j = 0; j < toEvict.Count; j++)
               {
                  var key = toEvict[j];

                  if (shard.Resources.Remove(key, out var evicted))
                  {
                     if (evicted.LastFencingToken > shard.EvictedFencingFloor)
                     {
                        shard.EvictedFencingFloor = evicted.LastFencingToken;
                     }

                     Interlocked.Decrement(ref _trackedResourceCount);
                  }
               }
            }
         }
      }

      if (signals is not null)
      {
         for (var i = 0; i < signals.Count; i++)
         {
            signals[i].TrySetResult(true);
         }
      }

      return new(removed);
   }

   /// <inheritdoc />
   public async ValueTask<bool> WaitForReleaseAsync(
      LeaseResource resource,
      TimeSpan timeout,
      LeaseMode requestedMode = LeaseMode.Exclusive,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();

      if (Volatile.Read(ref _disposed) != 0 || timeout <= TimeSpan.Zero)
      {
         return false;
      }

      var shard = GetShard(resource);
      var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
      Task<bool> waitTask;
      var earliestExpiryTicks = long.MaxValue;
      var registeredPendingWriter = false;

      lock (shard.Gate)
      {
         if (!shard.Resources.TryGetValue(resource, out var state))
         {
            return true;
         }

         PruneExpiredLocked(state, nowTicks);

         if (state.Holders.Count == 0)
         {
            return true;
         }

         for (var i = 0; i < state.Holders.Count; i++)
         {
            if (state.Holders[i].ExpiresAtUtcTicks < earliestExpiryTicks)
            {
               earliestExpiryTicks = state.Holders[i].ExpiresAtUtcTicks;
            }
         }

         if (_trackPendingWriters && requestedMode == LeaseMode.Exclusive)
         {
            state.PendingWriters++;
            registeredPendingWriter = true;
         }

         state.ReleaseSignal ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
         waitTask = state.ReleaseSignal.Task;
      }

      var effectiveTimeout = timeout;

      if (earliestExpiryTicks < long.MaxValue)
      {
         var untilExpiry = TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, earliestExpiryTicks - nowTicks));

         if (untilExpiry < effectiveTimeout)
         {
            effectiveTimeout = untilExpiry;
         }
      }

      try
      {
         return await waitTask.WaitAsync(effectiveTimeout, _timeProvider, ct).ConfigureAwait(false);
      }
      catch (TimeoutException)
      {
         return false;
      }
      finally
      {
         if (registeredPendingWriter)
         {
            TaskCompletionSource<bool>? unblockReadersSignal = null;

            lock (shard.Gate)
            {
               if (shard.Resources.TryGetValue(resource, out var stateAfter) && stateAfter.PendingWriters > 0)
               {
                  stateAfter.PendingWriters--;

                  if (stateAfter.PendingWriters == 0 && stateAfter.ReleaseSignal is not null)
                  {
                     unblockReadersSignal = stateAfter.ReleaseSignal;
                     stateAfter.ReleaseSignal = null;
                  }
               }
            }

            unblockReadersSignal?.TrySetResult(true);
         }
      }
   }

   /// <summary>Exports all resource fencing watermarks and active holders into a compact binary snapshot.</summary>
   public MemoryOwner<byte> ExportBinarySnapshot()
      => ExportBinarySnapshotAt(_timeProvider.GetUtcNow().UtcTicks);

   /// <summary>Deterministic timestamp snapshot export overload used by replicated state machines.</summary>
   public MemoryOwner<byte> ExportBinarySnapshotAt(long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         throw new ObjectDisposedException(nameof(InMemoryLeaseStore));
      }

      var entries = new List<(LeaseResource Resource, ulong LastToken, List<InMemoryLeaseHolder> ActiveHolders)>();
      var maxEvictedFloor = 0UL;
      var lockedCount = 0;

      try
      {
         for (var i = 0; i < _shards.Length; i++)
         {
            _shards[i].Gate.Enter();
            lockedCount++;
         }

         for (var i = 0; i < _shards.Length; i++)
         {
            var shard = _shards[i];

            if (shard.EvictedFencingFloor > maxEvictedFloor)
            {
               maxEvictedFloor = shard.EvictedFencingFloor;
            }

            foreach (var pair in shard.Resources)
            {
               if (LeaseValidation.IsValidUtcTicks(nowUtcTicks))
               {
                  PruneExpiredLocked(pair.Value, nowUtcTicks);
               }

               var holdersCopy = new List<InMemoryLeaseHolder>(pair.Value.Holders.Count);

               for (var j = 0; j < pair.Value.Holders.Count; j++)
               {
                  holdersCopy.Add(pair.Value.Holders[j]);
               }

               entries.Add((pair.Key, pair.Value.LastFencingToken, holdersCopy));
            }
         }
      }
      finally
      {
         for (var i = lockedCount - 1; i >= 0; i--)
         {
            _shards[i].Gate.Exit();
         }
      }

      Span<byte> initial = stackalloc byte[512];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteLittleEndian(SnapshotMagic);
         writer.WriteByte(SnapshotVersion);
         writer.WriteLittleEndian(maxEvictedFloor);
         writer.WriteLittleEndian(entries.Count);

         for (var i = 0; i < entries.Count; i++)
         {
            var item = entries[i];
            LeaseBinaryCodec.WriteResource(ref writer, item.Resource);
            writer.WriteLittleEndian(item.LastToken);
            writer.WriteLittleEndian(item.ActiveHolders.Count);

            for (var j = 0; j < item.ActiveHolders.Count; j++)
            {
               var holder = item.ActiveHolders[j];
               LeaseBinaryCodec.WriteUtf8String(ref writer, holder.OwnerId);
               LeaseBinaryCodec.WriteUtf8String(ref writer, holder.LeaseId);
               writer.WriteByte((byte)holder.Mode);
               writer.WriteLittleEndian(holder.FencingToken.Value);
               writer.WriteLittleEndian(holder.AcquiredAtUtcTicks);
               writer.WriteLittleEndian(holder.ExpiresAtUtcTicks);
               writer.WriteLittleEndian(holder.MaxConcurrency);
               LeaseBinaryCodec.WriteUtf8String(ref writer, holder.Metadata);
            }
         }

         var written = writer.WrittenSpan;
         var owner = new MemoryOwner<byte>(written.Length, clearArray: false);
         written.CopyTo(owner.Span);
         return owner;
      }
      finally
      {
         writer.Dispose();
      }
   }

   /// <summary>
   /// Atomically validates and restores fencing watermarks and active lease holders from a binary snapshot.
   /// Rejects malformed snapshots without mutating existing in-memory state.
   /// </summary>
   public Result<int, LeaseError> RestoreBinarySnapshot(ReadOnlySpan<byte> snapshot)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var reader = new ByteReader(snapshot);

      if (reader.BytesRemaining < 9)
      {
         return new(LeaseError.CorruptedData("Binary lease snapshot is truncated."));
      }

      var magic = reader.ReadLittleEndian<uint>();

      if (magic != SnapshotMagic)
      {
         return new(LeaseError.CorruptedData("Binary lease snapshot has an invalid magic header."));
      }

      var version = reader.ReadByte();
      var restoredEvictedFloor = 0UL;

      if (version == SnapshotVersion)
      {
         if (reader.BytesRemaining < 12)
         {
            return new(LeaseError.CorruptedData("Binary lease snapshot header is truncated."));
         }

         restoredEvictedFloor = reader.ReadLittleEndian<ulong>();
      }
      else if (version != SnapshotVersionV1)
      {
         return new(LeaseError.CorruptedData("Binary lease snapshot uses an unsupported version."));
      }

      var resourceCount = reader.ReadLittleEndian<int>();

      if (resourceCount < 0 || resourceCount > reader.BytesRemaining / MinEncodedResourceEntryBytes)
      {
         return new(LeaseError.CorruptedData("Binary lease snapshot resource count is invalid."));
      }

      if (_maxTrackedResources > 0 && resourceCount > _maxTrackedResources)
      {
         return new(LeaseError.StoreUnavailable("Binary lease snapshot exceeds MaxTrackedResources capacity."));
      }

      var parsedEntries = new List<(LeaseResource Resource, ulong LastToken, List<InMemoryLeaseHolder> Holders)>(
         Math.Min(resourceCount, MaxInitialListCapacity));
      var seenResources = new HashSet<LeaseResource>();
      var restoredHolders = 0;

      for (var i = 0; i < resourceCount; i++)
      {
         if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource) || reader.BytesRemaining < 12)
         {
            return new(LeaseError.CorruptedData("Binary lease snapshot resource entry is invalid or truncated."));
         }

         if (!seenResources.Add(resource))
         {
            return new(LeaseError.CorruptedData("Binary lease snapshot contains duplicate resource entries."));
         }

         var lastToken = reader.ReadLittleEndian<ulong>();
         var holderCount = reader.ReadLittleEndian<int>();

         if (holderCount < 0 || holderCount > reader.BytesRemaining / MinEncodedHolderEntryBytes)
         {
            return new(LeaseError.CorruptedData("Binary lease snapshot holder count is invalid."));
         }

         var holders = new List<InMemoryLeaseHolder>(Math.Min(holderCount, MaxInitialListCapacity));
         var seenLeaseIds = new HashSet<string>(StringComparer.Ordinal);
         LeaseMode expectedMode = 0;
         var minSemaphoreCap = int.MaxValue;

         for (var j = 0; j < holderCount; j++)
         {
            if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId, LeaseValidation.MaxIdentifierLength * 4)
               || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId, LeaseValidation.MaxIdentifierLength * 4)
               || reader.BytesRemaining < 29)
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot holder entry is truncated."));
            }

            if (LeaseValidation.ValidateOwnerId(ownerId).Failed || LeaseValidation.ValidateOwnerId(leaseId).Failed)
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot holder contains invalid owner or lease identifier."));
            }

            if (!seenLeaseIds.Add(leaseId))
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot contains duplicate lease identifiers for a resource."));
            }

            var rawMode = reader.ReadByte();

            if (rawMode is < 1 or > 3)
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot contains an invalid lease mode."));
            }

            var mode = (LeaseMode)rawMode;
            var fencing = new FencingToken(reader.ReadLittleEndian<ulong>());
            var acquiredTicks = reader.ReadLittleEndian<long>();
            var expiresTicks = reader.ReadLittleEndian<long>();
            var maxConc = reader.ReadLittleEndian<int>();

            if (!fencing.IsValid || fencing.Value > lastToken)
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot contains an invalid or out-of-range fencing token."));
            }

            if (!LeaseValidation.IsValidUtcTicks(acquiredTicks) || !LeaseValidation.IsValidUtcTicks(expiresTicks))
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot contains out-of-range UTC timestamp ticks."));
            }

            if (maxConc < 1)
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot contains an invalid concurrency limit."));
            }

            if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var metadata, LeaseValidation.MaxMetadataLength * 4))
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot holder metadata is truncated."));
            }

            var normalizedMeta = string.IsNullOrEmpty(metadata) ? null : metadata;

            if (LeaseValidation.ValidateMetadata(normalizedMeta).Failed)
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot holder metadata exceeds maximum length."));
            }

            if (j == 0)
            {
               expectedMode = mode;
            }
            else if (mode != expectedMode)
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot contains incompatible lease modes for a resource."));
            }

            if (mode == LeaseMode.Exclusive && j > 0)
            {
               return new(LeaseError.CorruptedData("Binary lease snapshot contains multiple Exclusive holders for a resource."));
            }

            if (mode == LeaseMode.Semaphore && maxConc < minSemaphoreCap)
            {
               minSemaphoreCap = maxConc;
            }

            holders.Add(new InMemoryLeaseHolder
            {
               OwnerId = ownerId,
               LeaseId = leaseId,
               Mode = mode,
               FencingToken = fencing,
               AcquiredAtUtcTicks = acquiredTicks,
               ExpiresAtUtcTicks = expiresTicks,
               MaxConcurrency = mode == LeaseMode.Semaphore ? maxConc : 1,
               Metadata = normalizedMeta
            });

            restoredHolders++;
         }

         if (expectedMode == LeaseMode.Semaphore && holders.Count > minSemaphoreCap)
         {
            return new(LeaseError.CorruptedData("Binary lease snapshot exceeds semaphore concurrency limit."));
         }

         parsedEntries.Add((resource, lastToken, holders));
      }

      if (reader.BytesRemaining != 0)
      {
         return new(LeaseError.CorruptedData("Binary lease snapshot contains unexpected trailing bytes."));
      }

      List<TaskCompletionSource<bool>>? pending = null;
      var lockedCount = 0;

      try
      {
         for (var i = 0; i < _shards.Length; i++)
         {
            _shards[i].Gate.Enter();
            lockedCount++;
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         for (var i = 0; i < _shards.Length; i++)
         {
            var shard = _shards[i];

            foreach (var existing in shard.Resources.Values)
            {
               if (existing.ReleaseSignal is not null)
               {
                  pending ??= [];
                  pending.Add(existing.ReleaseSignal);
                  existing.ReleaseSignal = null;
               }
            }

            shard.Resources.Clear();
            shard.EvictedFencingFloor = restoredEvictedFloor;
         }

         for (var i = 0; i < parsedEntries.Count; i++)
         {
            var item = parsedEntries[i];
            var shard = GetShard(item.Resource);
            var state = new InMemoryResourceState { LastFencingToken = item.LastToken };

            for (var k = 0; k < item.Holders.Count; k++)
            {
               state.Holders.Add(item.Holders[k]);
            }

            shard.Resources[item.Resource] = state;
         }

         Volatile.Write(ref _trackedResourceCount, parsedEntries.Count);
      }
      finally
      {
         for (var i = lockedCount - 1; i >= 0; i--)
         {
            _shards[i].Gate.Exit();
         }
      }

      if (pending is not null)
      {
         for (var i = 0; i < pending.Count; i++)
         {
            pending[i].TrySetResult(true);
         }
      }

      return new(restoredHolders);
   }

   /// <inheritdoc />
   public ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return ValueTask.CompletedTask;
      }

      List<TaskCompletionSource<bool>>? pending = null;

      for (var i = 0; i < _shards.Length; i++)
      {
         var shard = _shards[i];

         lock (shard.Gate)
         {
            foreach (var state in shard.Resources.Values)
            {
               if (state.ReleaseSignal is not null)
               {
                  pending ??= [];
                  pending.Add(state.ReleaseSignal);
                  state.ReleaseSignal = null;
               }
            }

            shard.Resources.Clear();
            shard.EvictedFencingFloor = 0UL;
         }
      }

      Volatile.Write(ref _trackedResourceCount, 0);

      if (pending is not null)
      {
         for (var i = 0; i < pending.Count; i++)
         {
            pending[i].TrySetResult(false);
         }
      }

      return ValueTask.CompletedTask;
   }

   private InMemoryLeaseShard GetShard(LeaseResource resource)
      => _shards[resource.GetHashCode() & _shardMask];

   private void ReclaimIdleResourcesAcrossShards(long nowUtcTicks)
   {
      for (var i = 0; i < _shards.Length; i++)
      {
         var shard = _shards[i];

         lock (shard.Gate)
         {
            ReclaimIdleResourcesInShardLocked(shard, nowUtcTicks);
         }
      }
   }

   private void ReclaimIdleResourcesInShardLocked(InMemoryLeaseShard shard, long nowUtcTicks)
   {
      List<LeaseResource>? toEvict = null;

      foreach (var pair in shard.Resources)
      {
         var state = pair.Value;
         PruneExpiredLocked(state, nowUtcTicks);

         if (state.Holders.Count == 0 && state.PendingWriters == 0 && state.ReleaseSignal is null)
         {
            toEvict ??= [];
            toEvict.Add(pair.Key);
         }
      }

      if (toEvict is null)
      {
         return;
      }

      for (var i = 0; i < toEvict.Count; i++)
      {
         if (shard.Resources.Remove(toEvict[i], out var evicted))
         {
            if (evicted.LastFencingToken > shard.EvictedFencingFloor)
            {
               shard.EvictedFencingFloor = evicted.LastFencingToken;
            }

            Interlocked.Decrement(ref _trackedResourceCount);
         }
      }
   }

   private static bool HasActiveLeaseIdLocked(InMemoryResourceState state, string leaseId)
   {
      for (var i = 0; i < state.Holders.Count; i++)
      {
         if (string.Equals(state.Holders[i].LeaseId, leaseId, StringComparison.Ordinal))
         {
            return true;
         }
      }

      return false;
   }

   private static int FindHolderIndexLocked(InMemoryResourceState state, string leaseId, FencingToken fencingToken)
   {
      for (var i = 0; i < state.Holders.Count; i++)
      {
         var candidate = state.Holders[i];

         if (string.Equals(candidate.LeaseId, leaseId, StringComparison.Ordinal) && candidate.FencingToken == fencingToken)
         {
            return i;
         }
      }

      return -1;
   }

   private static void PruneExpiredLocked(InMemoryResourceState state, long nowUtcTicks)
   {
      for (var i = state.Holders.Count - 1; i >= 0; i--)
      {
         if (nowUtcTicks >= state.Holders[i].ExpiresAtUtcTicks)
         {
            state.Holders.RemoveAt(i);
         }
      }
   }

   private static bool CanAcquireLocked(InMemoryResourceState state, LeaseMode requestedMode, int requestedMaxConcurrency)
   {
      if (state.Holders.Count == 0)
      {
         return true;
      }

      var activeMode = state.Holders[0].Mode;

      switch (requestedMode)
      {
         case LeaseMode.Exclusive:
            return false;

         case LeaseMode.Read:
            return activeMode == LeaseMode.Read && state.PendingWriters == 0;

         case LeaseMode.Semaphore:
         {
            if (activeMode != LeaseMode.Semaphore)
            {
               return false;
            }

            var effectiveCap = requestedMaxConcurrency;

            for (var i = 0; i < state.Holders.Count; i++)
            {
               if (state.Holders[i].MaxConcurrency < effectiveCap)
               {
                  effectiveCap = state.Holders[i].MaxConcurrency;
               }
            }

            return state.Holders.Count < effectiveCap;
         }

         default:
            return false;
      }
   }

   private static long AddTicksSaturating(long nowTicks, long deltaTicks)
   {
      var maxTicks = DateTimeOffset.MaxValue.UtcTicks;
      return deltaTicks >= maxTicks - nowTicks ? maxTicks : nowTicks + deltaTicks;
   }

   private static LeaseSnapshot ToSnapshot(LeaseResource resource, InMemoryLeaseHolder holder)
      => new(
         resource,
         holder.Mode,
         holder.OwnerId,
         holder.LeaseId,
         holder.FencingToken,
         new DateTimeOffset(holder.AcquiredAtUtcTicks, TimeSpan.Zero),
         new DateTimeOffset(holder.ExpiresAtUtcTicks, TimeSpan.Zero),
         holder.MaxConcurrency,
         holder.Metadata);
}
