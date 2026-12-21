using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Pluggable storage contract guaranteeing atomic lease acquisition, monotonic fencing tokens,
/// reader-writer upgrade/downgrade, counting semaphores, renewal, safe release, bulk owner eviction,
/// admin inspection, and break-glass revocation across single-binary and cluster backends.
/// </summary>
public interface ILeaseStore : IAsyncDisposable
{
   /// <summary>
   /// Atomically attempts to acquire a lease without waiting. Returns <see cref="LeaseErrorCode.AlreadyHeld"/>
   /// when the resource is contended.
   /// </summary>
   public ValueTask<Result<LeaseGrant, LeaseError>> TryAcquireAsync(
      LeaseAcquireRequest request,
      CancellationToken ct = default);

   /// <summary>
   /// Extends the lease deadline if and only if <paramref name="leaseId"/> and <paramref name="fencingToken"/>
   /// still match an active non-expired holder. Returns the new UTC expiration timestamp.
   /// </summary>
   public ValueTask<Result<DateTimeOffset, LeaseError>> RenewAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default);

   /// <summary>Releases an active lease if and only if <paramref name="leaseId"/> and <paramref name="fencingToken"/> match.</summary>
   public ValueTask<VoidResult<LeaseError>> ReleaseAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      CancellationToken ct = default);

   /// <summary>
   /// Atomically upgrades an active <see cref="LeaseMode.Read"/> lease to <see cref="LeaseMode.Exclusive"/>
   /// if and only if this holder is the sole active reader on <paramref name="resource"/>, advancing its fencing token.
   /// </summary>
   public ValueTask<Result<LeaseGrant, LeaseError>> UpgradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default);

   /// <summary>
   /// Atomically downgrades an active <see cref="LeaseMode.Exclusive"/> lease to <see cref="LeaseMode.Read"/>
   /// without releasing custody, advancing the fencing token and allowing concurrent readers to proceed.
   /// </summary>
   public ValueTask<Result<LeaseGrant, LeaseError>> DowngradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default);

   /// <summary>
   /// Administratively revokes a specific lease holder (when <paramref name="leaseId"/> is set)
   /// or all active holders on <paramref name="resource"/> (when <paramref name="leaseId"/> is <see langword="null"/>).
   /// Returns the number of revoked holders.
   /// </summary>
   public ValueTask<Result<int, LeaseError>> ForceRevokeAsync(
      LeaseResource resource,
      string? leaseId = null,
      CancellationToken ct = default);

   /// <summary>
   /// Releases all active leases owned by <paramref name="ownerId"/> across all resources (for node crash recovery or graceful drain).
   /// Returns the list of affected resources so callers can broadcast release wakeups.
   /// </summary>
   public ValueTask<Result<IReadOnlyList<LeaseResource>, LeaseError>> RevokeByOwnerAsync(
      string ownerId,
      CancellationToken ct = default);

   /// <summary>Returns all active non-expired holders currently holding <paramref name="resource"/>.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default);

   /// <summary>Lists active non-expired leases optionally filtered by <paramref name="kindFilter"/> and <paramref name="scopePrefix"/>.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default);

   /// <summary>Lists all active non-expired leases currently held by <paramref name="ownerId"/>.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default);

   /// <summary>Purges expired lease holders from storage and returns the number of removed entries.</summary>
   public ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default);
}
