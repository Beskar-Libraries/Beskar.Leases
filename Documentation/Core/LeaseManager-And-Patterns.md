# LeaseManager, Patterns & Operations

`LeaseManager` orchestrates acquisition waiting, automatic heartbeat renewal, safety-margin loss cancellation, re-entrant async flows, deadlock-free multi-locks, leader election, distributed barriers, and observer fan-out over any `ILeaseStore`.

## Standalone Builder vs. Dependency Injection

```csharp
// Standalone without DI
await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId("worker-01")
   .UseInMemoryStore(o => o.MaxTrackedResources = 100_000)
   .WithDefaultTtl(TimeSpan.FromSeconds(30))
   .WithDefaultAcquireTimeout(TimeSpan.FromSeconds(5))
   .WithAutoRenew(enabled: true, renewRatio: 0.45)
   .WithExpirySafetyMargin(TimeSpan.FromSeconds(2))
   .Build();

// Dependency Injection (safe with ValidateScopes = true, ValidateOnBuild = true)
services.AddBeskarLeases(b => b
   .WithOwnerId("api-01")
   .UseInMemoryStore());
```

## Concurrency Modes

### Exclusive Locks

At most one active holder exists per `LeaseResource`. Disposing the returned `ILeaseHandle` releases the lease immediately and notifies any waiting nodes.

### Writer-Fair Reader-Writer Locks & Atomic Transitions

- Multiple readers (`LeaseMode.Read`) can hold the same resource simultaneously.
- When an exclusive writer begins waiting, incoming readers yield so writers are never starved.
- A sole active reader can promote atomically via `await handle.UpgradeToWriteAsync()` without releasing the lock (returns `LeaseErrorCode.UpgradeBlocked` if other readers are active).
- An exclusive holder can demote atomically via `await handle.DowngradeToReadAsync()`, waking waiting readers immediately while advancing the fencing token.

### Counting Semaphores

Acquire up to `maxConcurrency` concurrent permits with `LeaseMode.Semaphore` (`manager.AcquireSemaphoreAsync(resource, maxConcurrency)` or `[SemaphoreLease]`).

### Re-Entrant Async Execution Flows

Pass `new LeaseAcquireOptions(AllowReentry: true)` or call `manager.AcquireReentrantAsync(resource)` so nested calls within the same `ExecutionContext` share the root handle via reference counting instead of self-deadlocking. The underlying lease releases only when the outermost handle disposes.

### Deadlock-Free Multi-Locks (`AcquireAllAsync`)

```csharp
var batchResult = await manager.AcquireAllAsync(
   [LeaseResource.Entity("account", fromId), LeaseResource.Entity("account", toId)]);

if (batchResult.IsSuccess)
{
   await using var batch = batchResult.Success;
   await TransferFundsAsync(fromId, toId, batch.LostToken);
}
```

`AcquireAllAsync` deduplicates and sorts resources canonically before acquiring them in order under a single shared batch timeout, preventing circular AB/BA deadlocks across concurrent workers. Any failure, mid-batch loss of an earlier handle, or cancellation releases all already-acquired handles cleanly in reverse order. `batch.LostToken` links every constituent lease's `LostToken`.

## Automatic Heartbeat Renewal & `LostToken`

`LeaseHandle` arms an independent expiry timer via `TimeProvider.CreateTimer` for every handle (even when `AutoRenew = false`). When `AutoRenew = true`, `LeaseHandle` also renews periodically based on `(Ttl - ExpirySafetyMargin) * RenewRatio`, scheduling renewals ahead of the hard deadline. If renewal fails (network split, force revocation, or store error) or remaining time crosses `ExpirySafetyMargin` (defaults to `TimeSpan.Zero`), `LostToken` cancels immediately and `IsLost` becomes `true`. Always link critical work to `lease.LostToken` (or use `LeaseDescriptor.RunAsync` / `manager.RunExclusiveAsync`, which link it automatically).

## Leader Election & Distributed Barriers

- **`LeaderElectionRunner`**: Competes for an exclusive lease via `manager.CreateLeaderElection(resource, options)`. Calls your `onLeading(lease, leaderCt)` delegate while leadership holds, cancels `leaderCt` immediately on loss, releases cleanly, and retries until stopped.
- **`DistributedBarrier`**: `manager.CreateBarrier("deploy-wave", participantCount: 3)` coordinates `N` nodes at numbered phases via `ArriveAndWaitAsync(phase, timeout)`, cleaning up its arrival slot cleanly on timeout or cancellation.

## Operational Inspection & Crash Eviction

- `InspectAsync(resource)` - returns current holders, modes, fencing tokens, expiry timestamps, and metadata.
- `ListActiveAsync(kindFilter, scopePrefix)` and `ListByOwnerAsync(ownerId)` - query active leases across the cluster.
- `ForceRevokeAsync(resource, leaseId?)` - emergency operator override revoking one or all holders on a resource.
- `RevokeByOwnerAsync(ownerId)` - instant bulk eviction when a crashed pod or worker is fenced off.
- `PurgeExpiredAsync()` - explicit sweep of expired lease entries.
