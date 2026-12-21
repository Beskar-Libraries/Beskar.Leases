using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Storage;
using Beskar.Leases.Tests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Tests;

public sealed class InMemoryStoreMatrixTests
{
   [Test]
   [MatrixDataSource]
   public async Task CrossModeCompatibilityMatrixEnforcesExactLockingSemantics(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode firstMode,
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode secondMode,
      [Matrix(1, 2, 4)] int semaphoreLimit)
   {
      await using var store = new InMemoryLeaseStore();
      var res = LeaseResource.Global($"mat-{firstMode.ToFastString()}-{secondMode.ToFastString()}-{semaphoreLimit.ToString(CultureInfo.InvariantCulture)}");

      var g1 = store.TryAcquire(new LeaseAcquireRequest(res, firstMode, "o1", "l1", TimeSpan.FromSeconds(30), semaphoreLimit));
      var g2 = store.TryAcquire(new LeaseAcquireRequest(res, secondMode, "o2", "l2", TimeSpan.FromSeconds(30), semaphoreLimit));

      var expectedSecondSuccess =
         (firstMode == LeaseMode.Read && secondMode == LeaseMode.Read)
         || (firstMode == LeaseMode.Semaphore && secondMode == LeaseMode.Semaphore && semaphoreLimit >= 2);

      await Assert.That(g1.IsSuccess).IsTrue();
      await Assert.That(g2.IsSuccess).IsEqualTo(expectedSecondSuccess);

      if (!expectedSecondSuccess)
      {
         await Assert.That(g2.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      }
   }

   [Test]
   [MatrixDataSource]
   public async Task ShardCountsAndResourceKindsPersistAndInspectCleanly(
      [Matrix(1, 4, 8, 16, 64)] int shardCount,
      [Matrix(LeaseResourceKind.Global, LeaseResourceKind.Entity, LeaseResourceKind.Table, LeaseResourceKind.TableRow, LeaseResourceKind.Partition, LeaseResourceKind.Tenant, LeaseResourceKind.Custom)] LeaseResourceKind kind)
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 10, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(new InMemoryLeaseStoreOptions { ShardCount = shardCount }, clock);
      var res = new LeaseResource(kind, "shard-scope", $"k-{shardCount.ToString(CultureInfo.InvariantCulture)}");

      var grant = store.TryAcquire(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "owner", "lease-1", TimeSpan.FromSeconds(30), 1, "meta-v1")).Success;
      var inspected = (await store.InspectAsync(res)).Success!;

      await Assert.That(inspected.Count).IsEqualTo(1);
      await Assert.That(inspected[0].Resource).IsEqualTo(res);
      await Assert.That(inspected[0].OwnerId).IsEqualTo("owner");
      await Assert.That(inspected[0].Metadata).IsEqualTo("meta-v1");
      await Assert.That(inspected[0].FencingToken).IsEqualTo(grant.FencingToken);
   }

   [Test]
   [MatrixDataSource]
   public async Task ExpiryBoundariesRespectExactTimestampSemantics(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode mode,
      [Matrix(9, 10, 11, 60)] int advanceSeconds)
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 11, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var res = LeaseResource.Global($"exp-{mode.ToFastString()}-{advanceSeconds.ToString(CultureInfo.InvariantCulture)}");

      var g1 = store.TryAcquire(new LeaseAcquireRequest(res, mode, "o1", "l1", TimeSpan.FromSeconds(10), 1)).Success;
      clock.Advance(TimeSpan.FromSeconds(advanceSeconds));

      var renewed = await store.RenewAsync(res, g1.LeaseId, g1.FencingToken, TimeSpan.FromSeconds(10));
      var expectedAlive = advanceSeconds < 10;

      await Assert.That(renewed.IsSuccess).IsEqualTo(expectedAlive);

      if (!expectedAlive)
      {
         await Assert.That(renewed.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
         var takeover = store.TryAcquire(new LeaseAcquireRequest(res, mode, "o2", "l2", TimeSpan.FromSeconds(10), 1));
         await Assert.That(takeover.IsSuccess).IsTrue();
         await Assert.That(takeover.Success.FencingToken).IsGreaterThan(g1.FencingToken);
      }
   }

   [Test]
   [MatrixDataSource]
   public async Task InvalidAcquireParametersFailFastWithoutMutatingStore(
      [Matrix("", "   ", "bad\0owner")] string ownerId,
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode mode)
   {
      await using var store = new InMemoryLeaseStore();
      var res = LeaseResource.Global("invalid-owner");

      var result = store.TryAcquire(new LeaseAcquireRequest(res, mode, ownerId, "lease-1", TimeSpan.FromSeconds(10), 2));

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
      await Assert.That(store.TrackedResourceCount).IsEqualTo(0);
   }
}
