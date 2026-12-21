using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Tests.Support;

internal sealed class NonWaitableStoreWrapper : ILeaseStore
{
   private readonly ILeaseStore _inner;
   private int _tryAcquireCalls;

   public NonWaitableStoreWrapper(ILeaseStore inner)
   {
      _inner = inner;
   }

   public int TryAcquireCalls => Volatile.Read(ref _tryAcquireCalls);

   public ValueTask<Result<LeaseGrant, LeaseError>> TryAcquireAsync(LeaseAcquireRequest request, CancellationToken ct = default)
   {
      Interlocked.Increment(ref _tryAcquireCalls);
      return _inner.TryAcquireAsync(request, ct);
   }

   public ValueTask<Result<DateTimeOffset, LeaseError>> RenewAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
      => _inner.RenewAsync(resource, leaseId, fencingToken, ttl, ct);

   public ValueTask<VoidResult<LeaseError>> ReleaseAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      CancellationToken ct = default)
      => _inner.ReleaseAsync(resource, leaseId, fencingToken, ct);

   public ValueTask<Result<LeaseGrant, LeaseError>> UpgradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
      => _inner.UpgradeAsync(resource, leaseId, fencingToken, ttl, ct);

   public ValueTask<Result<LeaseGrant, LeaseError>> DowngradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
      => _inner.DowngradeAsync(resource, leaseId, fencingToken, ttl, ct);

   public ValueTask<Result<int, LeaseError>> ForceRevokeAsync(
      LeaseResource resource,
      string? leaseId = null,
      CancellationToken ct = default)
      => _inner.ForceRevokeAsync(resource, leaseId, ct);

   public ValueTask<Result<IReadOnlyList<LeaseResource>, LeaseError>> RevokeByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
      => _inner.RevokeByOwnerAsync(ownerId, ct);

   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default)
      => _inner.InspectAsync(resource, ct);

   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default)
      => _inner.ListActiveAsync(kindFilter, scopePrefix, ct);

   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
      => _inner.ListByOwnerAsync(ownerId, ct);

   public ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default)
      => _inner.PurgeExpiredAsync(ct);

   public ValueTask DisposeAsync()
      => ValueTask.CompletedTask;
}
