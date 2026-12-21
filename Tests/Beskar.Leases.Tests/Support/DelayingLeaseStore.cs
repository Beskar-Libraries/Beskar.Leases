using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Tests.Support;

internal sealed class DelayingLeaseStore : ILeaseStore
{
   private readonly ILeaseStore _inner;

   public DelayingLeaseStore(ILeaseStore inner)
   {
      _inner = inner;
   }

   public Func<CancellationToken, Task>? OnAfterAcquireAsync { get; set; }

   public Func<CancellationToken, Task>? OnRenewAsync { get; set; }

   public Func<CancellationToken, Task>? OnReleaseAsync { get; set; }

   public Func<CancellationToken, Task>? OnUpgradeAsync { get; set; }

   public Func<CancellationToken, Task>? OnAfterUpgradeAsync { get; set; }

   public bool FailNextRenewWithStoreUnavailable { get; set; }

   public int ReleaseCalls { get; private set; }

   public async ValueTask<Result<LeaseGrant, LeaseError>> TryAcquireAsync(LeaseAcquireRequest request, CancellationToken ct = default)
   {
      var result = await _inner.TryAcquireAsync(request, ct).ConfigureAwait(false);

      if (OnAfterAcquireAsync is not null)
      {
         await OnAfterAcquireAsync(ct).ConfigureAwait(false);
      }

      return result;
   }

   public async ValueTask<Result<DateTimeOffset, LeaseError>> RenewAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (OnRenewAsync is not null)
      {
         await OnRenewAsync(ct).ConfigureAwait(false);
      }

      if (FailNextRenewWithStoreUnavailable)
      {
         FailNextRenewWithStoreUnavailable = false;
         return new(LeaseError.StoreUnavailable("Simulated transient outage."));
      }

      return await _inner.RenewAsync(resource, leaseId, fencingToken, ttl, ct).ConfigureAwait(false);
   }

   public async ValueTask<VoidResult<LeaseError>> ReleaseAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      CancellationToken ct = default)
   {
      ReleaseCalls++;

      if (OnReleaseAsync is not null)
      {
         await OnReleaseAsync(ct).ConfigureAwait(false);
      }

      return await _inner.ReleaseAsync(resource, leaseId, fencingToken, ct).ConfigureAwait(false);
   }

   public async ValueTask<Result<LeaseGrant, LeaseError>> UpgradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (OnUpgradeAsync is not null)
      {
         await OnUpgradeAsync(ct).ConfigureAwait(false);
      }

      var result = await _inner.UpgradeAsync(resource, leaseId, fencingToken, ttl, ct).ConfigureAwait(false);

      if (OnAfterUpgradeAsync is not null)
      {
         await OnAfterUpgradeAsync(ct).ConfigureAwait(false);
      }

      return result;
   }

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
