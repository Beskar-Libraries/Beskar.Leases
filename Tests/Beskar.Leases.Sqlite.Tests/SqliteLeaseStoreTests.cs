using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Sqlite.Tests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Sqlite.Tests;

public sealed class SqliteLeaseStoreTests
{
   [Test]
   [MatrixDataSource]
   public async Task CrossModeCompatibilityMatrixEnforcesExactLockingSemantics(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode firstMode,
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode secondMode,
      [Matrix(1, 2, 4)] int semaphoreLimit)
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var res = LeaseResource.Global($"sq-{firstMode.ToFastString()}-{secondMode.ToFastString()}-{semaphoreLimit.ToString(CultureInfo.InvariantCulture)}");

      var g1 = await store.TryAcquireAsync(new LeaseAcquireRequest(res, firstMode, "o1", "l1", TimeSpan.FromSeconds(30), semaphoreLimit));
      var g2 = await store.TryAcquireAsync(new LeaseAcquireRequest(res, secondMode, "o2", "l2", TimeSpan.FromSeconds(30), semaphoreLimit));

      var expectedSecond =
         (firstMode == LeaseMode.Read && secondMode == LeaseMode.Read)
         || (firstMode == LeaseMode.Semaphore && secondMode == LeaseMode.Semaphore && semaphoreLimit >= 2);

      await Assert.That(g1.IsSuccess).IsTrue();
      await Assert.That(g2.IsSuccess).IsEqualTo(expectedSecond);

      if (!expectedSecond)
      {
         await Assert.That(g2.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      }
   }

   [Test]
   [Arguments(LeaseResourceKind.Global)]
   [Arguments(LeaseResourceKind.Entity)]
   [Arguments(LeaseResourceKind.Table)]
   [Arguments(LeaseResourceKind.TableRow)]
   [Arguments(LeaseResourceKind.Partition)]
   [Arguments(LeaseResourceKind.Tenant)]
   [Arguments(LeaseResourceKind.Custom)]
   public async Task ExclusiveRenewReleaseAndMonotonicFencingWorkAcrossAllResourceKinds(LeaseResourceKind kind)
   {
      var clock = new FakeSqliteTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory(), clock);
      var res = new LeaseResource(kind, "scope", "k-1");

      var g1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromSeconds(20), 1, "m1"))).Success;
      clock.Advance(TimeSpan.FromSeconds(10));

      var renewed = await store.RenewAsync(res, g1.LeaseId, g1.FencingToken, TimeSpan.FromSeconds(20));
      var inspected = (await store.InspectAsync(res)).Success!;
      var released = await store.ReleaseAsync(res, g1.LeaseId, g1.FencingToken);
      var g2 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "n2", "l2", TimeSpan.FromSeconds(20)))).Success;

      await Assert.That(renewed.IsSuccess).IsTrue();
      await Assert.That(renewed.Success).IsEqualTo(clock.GetUtcNow().AddSeconds(20));
      await Assert.That(inspected.Count).IsEqualTo(1);
      await Assert.That(inspected[0].Metadata).IsEqualTo("m1");
      await Assert.That(released.IsSuccess).IsTrue();
      await Assert.That(g2.FencingToken).IsGreaterThan(g1.FencingToken);
   }

   [Test]
   public async Task AtomicUpgradeAndDowngradeEnforceSingleReaderAndInvalidModeTransitions()
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var res = LeaseResource.Table("public", "ledger");

      var r1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Read, "o1", "l1", TimeSpan.FromSeconds(30)))).Success;
      var r2 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Read, "o2", "l2", TimeSpan.FromSeconds(30)))).Success;

      var blocked = await store.UpgradeAsync(res, r1.LeaseId, r1.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(blocked.Failed).IsTrue();
      await Assert.That(blocked.Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);

      var badDowngradeFromRead = await store.DowngradeAsync(res, r1.LeaseId, r1.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(badDowngradeFromRead.Failed).IsTrue();
      await Assert.That(badDowngradeFromRead.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);

      await store.ReleaseAsync(res, r2.LeaseId, r2.FencingToken);

      var upgraded = await store.UpgradeAsync(res, r1.LeaseId, r1.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(upgraded.IsSuccess).IsTrue();
      await Assert.That(upgraded.Success.Mode).IsEqualTo(LeaseMode.Exclusive);
      await Assert.That(upgraded.Success.FencingToken).IsGreaterThan(r2.FencingToken);

      var badUpgradeFromExclusive = await store.UpgradeAsync(res, upgraded.Success.LeaseId, upgraded.Success.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(badUpgradeFromExclusive.Failed).IsTrue();
      await Assert.That(badUpgradeFromExclusive.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);

      var downgraded = await store.DowngradeAsync(res, upgraded.Success.LeaseId, upgraded.Success.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(downgraded.IsSuccess).IsTrue();
      await Assert.That(downgraded.Success.Mode).IsEqualTo(LeaseMode.Read);
      await Assert.That(downgraded.Success.FencingToken).IsGreaterThan(upgraded.Success.FencingToken);

      var concurrentReader = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Read, "o3", "l3", TimeSpan.FromSeconds(30)));
      await Assert.That(concurrentReader.IsSuccess).IsTrue();
   }

   [Test]
   [Arguments(LeaseMode.Semaphore)]
   public async Task SemaphoreCannotUpgradeOrDowngrade(LeaseMode mode)
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var res = LeaseResource.Global("sem-no-trans");
      var grant = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, mode, "o1", "l1", TimeSpan.FromSeconds(30), 2))).Success;

      var up = await store.UpgradeAsync(res, grant.LeaseId, grant.FencingToken, TimeSpan.FromSeconds(30));
      var down = await store.DowngradeAsync(res, grant.LeaseId, grant.FencingToken, TimeSpan.FromSeconds(30));

      await Assert.That(up.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);
      await Assert.That(down.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);
   }

   [Test]
   public async Task ExpiryTakeoverPurgeAndOverflowSaturationWorkDeterministically()
   {
      var clock = new FakeSqliteTimeProvider(new DateTimeOffset(2026, 2, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory(), clock);
      var res1 = LeaseResource.Global("exp-1");
      var res2 = LeaseResource.Global("max-ttl");

      var g1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res1, LeaseMode.Exclusive, "o1", "l1", TimeSpan.FromSeconds(10)))).Success;
      var maxGrant = (await store.TryAcquireAsync(new LeaseAcquireRequest(res2, LeaseMode.Exclusive, "o2", "l2", TimeSpan.MaxValue))).Success;
      await Assert.That(maxGrant.ExpiresAtUtc).IsEqualTo(DateTimeOffset.MaxValue);

      clock.Advance(TimeSpan.FromSeconds(11));

      var staleRenew = await store.RenewAsync(res1, g1.LeaseId, g1.FencingToken, TimeSpan.FromSeconds(10));
      await Assert.That(staleRenew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);

      var purged = await store.PurgeExpiredAsync();
      await Assert.That(purged.Success).IsEqualTo(1);

      var takeover = (await store.TryAcquireAsync(new LeaseAcquireRequest(res1, LeaseMode.Exclusive, "o3", "l3", TimeSpan.FromSeconds(10)))).Success;
      await Assert.That(takeover.FencingToken).IsGreaterThan(g1.FencingToken);
   }

   [Test]
   [MatrixDataSource]
   public async Task ListActiveAndListByOwnerFilterAccurately(
      [Matrix(null, LeaseResourceKind.Global, LeaseResourceKind.Entity, LeaseResourceKind.Table)] LeaseResourceKind? kindFilter,
      [Matrix(null, "ord", "pub", "none")] string? scopePrefix)
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      await store.TryAcquireAsync(new LeaseAcquireRequest(LeaseResource.Global("g1"), LeaseMode.Exclusive, "owner-a", "l1", TimeSpan.FromSeconds(30)));
      await store.TryAcquireAsync(new LeaseAcquireRequest(LeaseResource.Entity("orders", "1"), LeaseMode.Exclusive, "owner-a", "l2", TimeSpan.FromSeconds(30)));
      await store.TryAcquireAsync(new LeaseAcquireRequest(LeaseResource.Table("public", "ledger"), LeaseMode.Exclusive, "owner-b", "l3", TimeSpan.FromSeconds(30)));

      var listed = (await store.ListActiveAsync(kindFilter, scopePrefix)).Success!;

      for (var i = 0; i < listed.Count; i++)
      {
         if (kindFilter.HasValue)
         {
            await Assert.That(listed[i].Resource.Kind).IsEqualTo(kindFilter.Value);
         }

         if (scopePrefix is not null)
         {
            await Assert.That(listed[i].Resource.Scope.StartsWith(scopePrefix, StringComparison.Ordinal)).IsTrue();
         }
      }

      var ownerA = (await store.ListByOwnerAsync("owner-a")).Success!;
      await Assert.That(ownerA.Count).IsEqualTo(2);
   }

   [Test]
   public async Task WalFilePersistsMonotonicFencingAcrossRestartsAndHandlesMultiManagerContention()
   {
      var tempDir = Path.Combine(Path.GetTempPath(), $"beskar-sqlite-test-{Guid.NewGuid():N}");
      Directory.CreateDirectory(tempDir);
      var dbPath = Path.Combine(tempDir, "leases.db");

      try
      {
         FencingToken firstToken;
         var res = LeaseResource.Entity("invoice", "inv-1");

         await using (var m1 = LeaseManager.CreateBuilder().WithOwnerId("w1").UseSqliteFile(dbPath).WithAutoRenew(false).Build())
         await using (var m2 = LeaseManager.CreateBuilder().WithOwnerId("w2").UseSqliteFile(dbPath).WithAutoRenew(false).Build())
         {
            await using var l1 = (await m1.AcquireAsync(res)).Success!;
            firstToken = l1.FencingToken;
            var blocked = await m2.TryAcquireAsync(res);
            await Assert.That(blocked.Failed).IsTrue();
            await Assert.That(blocked.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
         }

         await using (var m3 = LeaseManager.CreateBuilder().WithOwnerId("w3").UseSqliteFile(dbPath).WithAutoRenew(false).Build())
         {
            await using var l3 = (await m3.AcquireAsync(res)).Success!;
            await Assert.That(l3.FencingToken).IsGreaterThan(firstToken);

            var r2 = LeaseResource.Entity("invoice", "inv-2");
            _ = (await m3.AcquireAsync(r2)).Success!;
            var revoked = (await m3.RevokeByOwnerAsync("w3")).Success;
            await Assert.That(revoked).IsEqualTo(2);
         }
      }
      finally
      {
         try
         {
            Directory.Delete(tempDir, recursive: true);
         }
         catch
         {
         }
      }
   }

   [Test]
   public async Task ForceRevokeSingleAndAllAndDisposedStoreGuardsBehaveProperly()
   {
      var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var res = LeaseResource.Global("rev");

      var s1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "a", "la", TimeSpan.FromSeconds(30), 3))).Success;
      _ = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "b", "lb", TimeSpan.FromSeconds(30), 3))).Success;

      var revOne = await store.ForceRevokeAsync(res, s1.LeaseId);
      var revAll = await store.ForceRevokeAsync(res, null);

      await Assert.That(revOne.Success).IsEqualTo(1);
      await Assert.That(revAll.Success).IsEqualTo(1);

      await store.DisposeAsync();
      await store.DisposeAsync();

      await Assert.That((await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "a", "la", TimeSpan.FromSeconds(5)))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.RenewAsync(res, "la", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ReleaseAsync(res, "la", new FencingToken(1UL))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.UpgradeAsync(res, "la", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.DowngradeAsync(res, "la", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.InspectAsync(res)).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ListActiveAsync()).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ListByOwnerAsync("a")).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ForceRevokeAsync(res)).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.RevokeByOwnerAsync("a")).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.PurgeExpiredAsync()).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
   }

   [Test]
   public async Task BuilderExtensionsSupportInMemoryAndConnectionStringModes()
   {
      await using var inMemMgr = LeaseManager.CreateBuilder().WithOwnerId("sq-mem").UseSqliteInMemory().WithAutoRenew(false).Build();
      await using var connMgr = LeaseManager.CreateBuilder().WithOwnerId("sq-conn").UseSqliteStore("Data Source=:memory:", o => o.EnableWalMode = false).WithAutoRenew(false).Build();

      await using var l1 = (await inMemMgr.AcquireGlobalAsync("a")).Success!;
      await using var l2 = (await connMgr.AcquireGlobalAsync("b")).Success!;

      await Assert.That(l1.FencingToken.Value).IsEqualTo(1UL);
      await Assert.That(l2.FencingToken.Value).IsEqualTo(1UL);
   }
}
