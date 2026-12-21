using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Enterprise distributed lease manager coordinating exclusive locks, writer-fair reader-writer locks,
/// counting semaphores, async-flow re-entrancy, deadlock-free multi-locks, leader election,
/// cluster barriers, automatic renewal heartbeats, and cross-node push wakeups.
/// </summary>
public interface ILeaseManager : IAsyncDisposable
{
   /// <summary>Gets the logical cluster node or worker identifier used by this manager.</summary>
   public string OwnerId { get; }

   /// <summary>Gets the underlying <see cref="ILeaseStore"/>.</summary>
   public ILeaseStore Store { get; }

   /// <summary>Gets the configured default manager options.</summary>
   public LeaseManagerOptions Options { get; }

   /// <summary>
   /// Attempts to acquire a lease immediately without waiting. Returns <see cref="LeaseErrorCode.AlreadyHeld"/> on contention.
   /// </summary>
   public ValueTask<Result<ILeaseHandle, LeaseError>> TryAcquireAsync(
      LeaseResource resource,
      LeaseMode mode = LeaseMode.Exclusive,
      int maxConcurrency = 1,
      LeaseAcquireOptions options = default,
      CancellationToken ct = default);

   /// <summary>
   /// Acquires a lease, waiting up to the configured timeout using zero-polling store signals,
   /// cross-node notification bus wakeups, or adaptive polling backoff.
   /// </summary>
   public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireAsync(
      LeaseResource resource,
      LeaseMode mode = LeaseMode.Exclusive,
      int maxConcurrency = 1,
      LeaseAcquireOptions options = default,
      CancellationToken ct = default);

   /// <summary>
   /// Acquires multiple exclusive leases in canonical sorted order to guarantee deadlock freedom,
   /// automatically rolling back already-acquired locks if any acquisition fails or times out.
   /// </summary>
   public ValueTask<Result<IMultiLeaseHandle, LeaseError>> AcquireAllAsync(
      IReadOnlyList<LeaseResource> resources,
      LeaseAcquireOptions options = default,
      CancellationToken ct = default);

   /// <summary>Inspects all active holders currently on <paramref name="resource"/>.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default);

   /// <summary>Lists active leases across the store, optionally filtered by resource kind or scope prefix.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default);

   /// <summary>Lists all active leases held by <paramref name="ownerId"/>.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default);

   /// <summary>Administratively force-revokes one or all holders on <paramref name="resource"/> and notifies waiters.</summary>
   public ValueTask<Result<int, LeaseError>> ForceRevokeAsync(
      LeaseResource resource,
      string? leaseId = null,
      CancellationToken ct = default);

   /// <summary>
   /// Bulk-revokes all active leases held by <paramref name="ownerId"/> (for node crash recovery or graceful drain)
   /// and broadcasts release notifications for every affected resource.
   /// </summary>
   public ValueTask<Result<int, LeaseError>> RevokeByOwnerAsync(
      string ownerId,
      CancellationToken ct = default);

   /// <summary>Subscribes a live <see cref="ILeaseObserver"/> to lifecycle events until the returned token is disposed.</summary>
   public IDisposable Subscribe(ILeaseObserver observer);

   /// <summary>Purges expired lease holders from storage.</summary>
   public ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default);
}
