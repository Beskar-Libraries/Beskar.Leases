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

public sealed class InMemoryLeaseStoreTests
{
   [Test]
   [Arguments(LeaseResourceKind.Global)]
   [Arguments(LeaseResourceKind.Entity)]
   [Arguments(LeaseResourceKind.Table)]
   [Arguments(LeaseResourceKind.TableRow)]
   [Arguments(LeaseResourceKind.Partition)]
   [Arguments(LeaseResourceKind.Tenant)]
   [Arguments(LeaseResourceKind.Custom)]
   public async Task ExclusiveLeaseBlocksContendersAndAdvancesFencingMonotonicallyAcrossAllResourceKinds(LeaseResourceKind kind)
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var resource = new LeaseResource(kind, "scope", "key-1");

      var g1 = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromSeconds(30)));
      var blocked = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Exclusive, "n2", "l2", TimeSpan.FromSeconds(30)));
      var released = store.Release(resource, "l1", g1.Success.FencingToken);
      var g2 = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Exclusive, "n2", "l2", TimeSpan.FromSeconds(30)));

      await Assert.That(g1.IsSuccess).IsTrue();
      await Assert.That(g1.Success.FencingToken.Value).IsEqualTo(1UL);
      await Assert.That(blocked.Failed).IsTrue();
      await Assert.That(blocked.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(released.IsSuccess).IsTrue();
      await Assert.That(g2.IsSuccess).IsTrue();
      await Assert.That(g2.Success.FencingToken.Value).IsEqualTo(2UL);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(1);
   }

   [Test]
   [Arguments(1)]
   [Arguments(2)]
   [Arguments(4)]
   [Arguments(8)]
   [Arguments(16)]
   public async Task CountingSemaphoreEnforcesExactMaxConcurrencyAndAllowsReentryAfterRelease(int maxConcurrency)
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 2, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var resource = LeaseResource.Global($"sem-{maxConcurrency.ToString(CultureInfo.InvariantCulture)}");
      var grants = new List<LeaseGrant>(maxConcurrency);

      for (var i = 0; i < maxConcurrency; i++)
      {
         var id = $"l-{i.ToString(CultureInfo.InvariantCulture)}";
         var res = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Semaphore, "owner", id, TimeSpan.FromSeconds(30), maxConcurrency));
         await Assert.That(res.IsSuccess).IsTrue();
         grants.Add(res.Success);
      }

      var overflow = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Semaphore, "owner", "extra", TimeSpan.FromSeconds(30), maxConcurrency));
      await Assert.That(overflow.Failed).IsTrue();
      await Assert.That(overflow.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);

      var rel = store.Release(resource, grants[0].LeaseId, grants[0].FencingToken);
      var replacement = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Semaphore, "owner", "replacement", TimeSpan.FromSeconds(30), maxConcurrency));

      await Assert.That(rel.IsSuccess).IsTrue();
      await Assert.That(replacement.IsSuccess).IsTrue();
      await Assert.That(replacement.Success.FencingToken).IsGreaterThan(grants[^1].FencingToken);
   }

   [Test]
   [Arguments(1)]
   [Arguments(3)]
   [Arguments(7)]
   public async Task SharedReadersCoexistBlockExclusiveAndAllowExclusiveAfterAllRelease(int readerCount)
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 3, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var resource = LeaseResource.Table("public", "orders");
      var readers = new List<LeaseGrant>(readerCount);

      for (var i = 0; i < readerCount; i++)
      {
         var r = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Read, $"r-{i.ToString(CultureInfo.InvariantCulture)}", $"lr-{i.ToString(CultureInfo.InvariantCulture)}", TimeSpan.FromSeconds(30)));
         await Assert.That(r.IsSuccess).IsTrue();
         readers.Add(r.Success);
      }

      var blockedWrite = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Exclusive, "w1", "lw1", TimeSpan.FromSeconds(30)));
      await Assert.That(blockedWrite.Failed).IsTrue();
      await Assert.That(blockedWrite.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);

      for (var i = 0; i < readers.Count; i++)
      {
         var rel = store.Release(resource, readers[i].LeaseId, readers[i].FencingToken);
         await Assert.That(rel.IsSuccess).IsTrue();
      }

      var write = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Exclusive, "w1", "lw1", TimeSpan.FromSeconds(30)));
      await Assert.That(write.IsSuccess).IsTrue();
   }

   [Test]
   public async Task WriterFairnessBlocksNewReadersWhileExclusiveWriterIsWaiting()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 3, 2, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var resource = LeaseResource.Table("public", "ledger");

      var reader1 = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Read, "r1", "lr1", TimeSpan.FromSeconds(30))).Success;
      using var cts = new CancellationTokenSource();
      var waitTask = store.WaitForReleaseAsync(resource, TimeSpan.FromSeconds(5), LeaseMode.Exclusive, cts.Token).AsTask();

      var blockedReader2 = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Read, "r2", "lr2", TimeSpan.FromSeconds(30)));
      await Assert.That(blockedReader2.Failed).IsTrue();
      await Assert.That(blockedReader2.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);

      store.Release(resource, reader1.LeaseId, reader1.FencingToken);
      var woke = await waitTask;
      await Assert.That(woke).IsTrue();
   }

   [Test]
   public async Task UpgradeAndDowngradeEnforceSingleReaderRuleAndAdvanceFencingTokens()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 3, 3, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var resource = LeaseResource.Table("public", "accounts");

      var r1 = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Read, "n1", "l1", TimeSpan.FromSeconds(30))).Success;
      var r2 = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Read, "n2", "l2", TimeSpan.FromSeconds(30))).Success;

      var blockedUpgrade = await store.UpgradeAsync(resource, r1.LeaseId, r1.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(blockedUpgrade.Failed).IsTrue();
      await Assert.That(blockedUpgrade.Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);

      store.Release(resource, r2.LeaseId, r2.FencingToken);

      var upgraded = await store.UpgradeAsync(resource, r1.LeaseId, r1.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(upgraded.IsSuccess).IsTrue();
      await Assert.That(upgraded.Success.Mode).IsEqualTo(LeaseMode.Exclusive);
      await Assert.That(upgraded.Success.FencingToken).IsGreaterThan(r2.FencingToken);

      var blockedReaderDuringWrite = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Read, "n3", "l3", TimeSpan.FromSeconds(30)));
      await Assert.That(blockedReaderDuringWrite.Failed).IsTrue();

      var downgraded = await store.DowngradeAsync(resource, upgraded.Success.LeaseId, upgraded.Success.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(downgraded.IsSuccess).IsTrue();
      await Assert.That(downgraded.Success.Mode).IsEqualTo(LeaseMode.Read);
      await Assert.That(downgraded.Success.FencingToken).IsGreaterThan(upgraded.Success.FencingToken);

      var readerAfterDowngrade = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Read, "n3", "l3", TimeSpan.FromSeconds(30)));
      await Assert.That(readerAfterDowngrade.IsSuccess).IsTrue();
   }

   [Test]
   [Arguments(LeaseMode.Exclusive)]
   [Arguments(LeaseMode.Semaphore)]
   public async Task UpgradeFromNonReadModeReturnsInvalidModeTransition(LeaseMode initialMode)
   {
      await using var store = new InMemoryLeaseStore();
      var resource = LeaseResource.Global($"up-{initialMode.ToFastString()}");
      var grant = store.TryAcquire(new LeaseAcquireRequest(resource, initialMode, "o1", "l1", TimeSpan.FromSeconds(30), 2)).Success;

      var result = await store.UpgradeAsync(resource, grant.LeaseId, grant.FencingToken, TimeSpan.FromSeconds(30));

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);
   }

   [Test]
   [Arguments(LeaseMode.Read)]
   [Arguments(LeaseMode.Semaphore)]
   public async Task DowngradeFromNonExclusiveModeReturnsInvalidModeTransition(LeaseMode initialMode)
   {
      await using var store = new InMemoryLeaseStore();
      var resource = LeaseResource.Global($"down-{initialMode.ToFastString()}");
      var grant = store.TryAcquire(new LeaseAcquireRequest(resource, initialMode, "o1", "l1", TimeSpan.FromSeconds(30), 2)).Success;

      var result = await store.DowngradeAsync(resource, grant.LeaseId, grant.FencingToken, TimeSpan.FromSeconds(30));

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);
   }

   [Test]
   public async Task ExpirationAdvancesFencingTokenAndRejectsStaleRenewOrRelease()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 4, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var resource = LeaseResource.Entity("job", "j-1");

      var g1 = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromSeconds(10))).Success;
      clock.Advance(TimeSpan.FromSeconds(5));

      var renewed = await store.RenewAsync(resource, g1.LeaseId, g1.FencingToken, TimeSpan.FromSeconds(10));
      await Assert.That(renewed.IsSuccess).IsTrue();
      await Assert.That(renewed.Success).IsEqualTo(clock.GetUtcNow().AddSeconds(10));

      clock.Advance(TimeSpan.FromSeconds(11));

      var expiredRenew = await store.RenewAsync(resource, g1.LeaseId, g1.FencingToken, TimeSpan.FromSeconds(10));
      var g2 = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Exclusive, "n2", "l2", TimeSpan.FromSeconds(10)));
      var staleRelease = store.Release(resource, g1.LeaseId, g1.FencingToken);

      await Assert.That(expiredRenew.Failed).IsTrue();
      await Assert.That(expiredRenew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(g2.IsSuccess).IsTrue();
      await Assert.That(g2.Success.FencingToken).IsGreaterThan(g1.FencingToken);
      await Assert.That(staleRelease.Failed).IsTrue();
      await Assert.That(staleRelease.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
   }

   [Test]
   public async Task ReleaseAndRenewRejectMismatchedLeaseIdAndFencingToken()
   {
      await using var store = new InMemoryLeaseStore();
      var resource = LeaseResource.Global("mismatch");
      var grant = store.TryAcquire(new LeaseAcquireRequest(resource, LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromSeconds(30))).Success;

      var badIdRelease = store.Release(resource, "wrong", grant.FencingToken);
      var badTokenRelease = store.Release(resource, grant.LeaseId, grant.FencingToken.Next());
      var badIdRenew = await store.RenewAsync(resource, "wrong", grant.FencingToken, TimeSpan.FromSeconds(30));
      var badTokenRenew = await store.RenewAsync(resource, grant.LeaseId, grant.FencingToken.Next(), TimeSpan.FromSeconds(30));
      var badTtlRenew = await store.RenewAsync(resource, grant.LeaseId, grant.FencingToken, TimeSpan.Zero);

      await Assert.That(badIdRelease.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(badTokenRelease.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(badIdRenew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(badTokenRenew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(badTtlRenew.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(1);
   }

   [Test]
   public async Task ForceRevokeAndRevokeByOwnerIsolateTargetHolders()
   {
      await using var store = new InMemoryLeaseStore();
      var sem = LeaseResource.Global("sem-revoke");
      var r1 = LeaseResource.Entity("order", 1);
      var r2 = LeaseResource.Entity("order", 2);
      var r3 = LeaseResource.Entity("order", 3);

      var s1 = store.TryAcquire(new LeaseAcquireRequest(sem, LeaseMode.Semaphore, "a", "la1", TimeSpan.FromSeconds(30), 3)).Success;
      _ = store.TryAcquire(new LeaseAcquireRequest(sem, LeaseMode.Semaphore, "b", "lb1", TimeSpan.FromSeconds(30), 3)).Success;
      _ = store.TryAcquire(new LeaseAcquireRequest(r1, LeaseMode.Exclusive, "dead-node", "ld1", TimeSpan.FromSeconds(30))).Success;
      _ = store.TryAcquire(new LeaseAcquireRequest(r2, LeaseMode.Exclusive, "dead-node", "ld2", TimeSpan.FromSeconds(30))).Success;
      _ = store.TryAcquire(new LeaseAcquireRequest(r3, LeaseMode.Exclusive, "healthy-node", "lh1", TimeSpan.FromSeconds(30))).Success;

      var singleRevoke = store.ForceRevoke(sem, s1.LeaseId);
      var allSemRevoke = store.ForceRevoke(sem, null);
      var ownerRevoke = store.RevokeByOwner("dead-node");
      var healthyRemaining = (await store.ListByOwnerAsync("healthy-node")).Success!;

      await Assert.That(singleRevoke.Success).IsEqualTo(1);
      await Assert.That(allSemRevoke.Success).IsEqualTo(1);
      await Assert.That(ownerRevoke.Success!.Count).IsEqualTo(2);
      await Assert.That(healthyRemaining.Count).IsEqualTo(1);
      await Assert.That(healthyRemaining[0].Resource).IsEqualTo(r3);
   }

   [Test]
   [MatrixDataSource]
   public async Task ListActiveFiltersByKindAndScopePrefixAccurately(
      [Matrix(null, LeaseResourceKind.Global, LeaseResourceKind.Entity, LeaseResourceKind.Table)] LeaseResourceKind? kindFilter,
      [Matrix(null, "ord", "pub", "missing")] string? scopePrefix)
   {
      await using var store = new InMemoryLeaseStore();
      _ = store.TryAcquire(new LeaseAcquireRequest(LeaseResource.Global("g1"), LeaseMode.Exclusive, "o", "l1", TimeSpan.FromSeconds(30)));
      _ = store.TryAcquire(new LeaseAcquireRequest(LeaseResource.Entity("orders", "1"), LeaseMode.Exclusive, "o", "l2", TimeSpan.FromSeconds(30)));
      _ = store.TryAcquire(new LeaseAcquireRequest(LeaseResource.Entity("order-items", "2"), LeaseMode.Exclusive, "o", "l3", TimeSpan.FromSeconds(30)));
      _ = store.TryAcquire(new LeaseAcquireRequest(LeaseResource.Table("public", "ledger"), LeaseMode.Exclusive, "o", "l4", TimeSpan.FromSeconds(30)));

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

      if (scopePrefix == "missing")
      {
         await Assert.That(listed.Count).IsEqualTo(0);
      }
   }

   [Test]
   public async Task MaxTrackedResourcesCapsDistinctResourcesAndRecoversAfterPurge()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 5, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(new InMemoryLeaseStoreOptions { MaxTrackedResources = 3, ShardCount = 4 }, clock);

      var g1 = store.TryAcquire(new LeaseAcquireRequest(LeaseResource.Global("k1"), LeaseMode.Exclusive, "o", "l1", TimeSpan.FromSeconds(5)));
      var g2 = store.TryAcquire(new LeaseAcquireRequest(LeaseResource.Global("k2"), LeaseMode.Exclusive, "o", "l2", TimeSpan.FromSeconds(5)));
      var g3 = store.TryAcquire(new LeaseAcquireRequest(LeaseResource.Global("k3"), LeaseMode.Exclusive, "o", "l3", TimeSpan.FromSeconds(5)));
      var g4 = store.TryAcquire(new LeaseAcquireRequest(LeaseResource.Global("k4"), LeaseMode.Exclusive, "o", "l4", TimeSpan.FromSeconds(5)));

      await Assert.That(g1.IsSuccess).IsTrue();
      await Assert.That(g2.IsSuccess).IsTrue();
      await Assert.That(g3.IsSuccess).IsTrue();
      await Assert.That(g4.Failed).IsTrue();
      await Assert.That(g4.Error.Code).IsEqualTo(LeaseErrorCode.StoreUnavailable);
      await Assert.That(store.TrackedResourceCount).IsEqualTo(3);

      clock.Advance(TimeSpan.FromSeconds(10));
      var purged = store.PurgeExpiredAt(clock.GetUtcNow().UtcTicks);
      await Assert.That(purged.Success).IsEqualTo(3);
   }

   [Test]
   public async Task BinarySnapshotRoundTripsAndRejectsEveryTruncatedOrCorruptedSnapshotAtomically()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero));
      await using var source = new InMemoryLeaseStore(timeProvider: clock);
      var r1 = LeaseResource.Global("snap-1");
      var r2 = LeaseResource.Entity("order", "42");

      var g1 = source.TryAcquire(new LeaseAcquireRequest(r1, LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromMinutes(5), 1, "meta-1")).Success;
      _ = source.TryAcquire(new LeaseAcquireRequest(r2, LeaseMode.Semaphore, "n2", "l2", TimeSpan.FromMinutes(5), 4, "meta-2")).Success;

      using var exported = source.ExportBinarySnapshot();
      var snapshotBytes = exported.Span.ToArray();

      await using var target = new InMemoryLeaseStore(timeProvider: clock);
      var sentinel = LeaseResource.Global("existing-before-bad-restore");
      _ = target.TryAcquire(new LeaseAcquireRequest(sentinel, LeaseMode.Exclusive, "keep", "lk", TimeSpan.FromMinutes(5))).Success;

      for (var cut = 0; cut < snapshotBytes.Length; cut++)
      {
         var truncated = target.RestoreBinarySnapshot(snapshotBytes.AsSpan(0, cut));
         await Assert.That(truncated.Failed).IsTrue();
         await Assert.That(truncated.Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      var badMagic = snapshotBytes.ToArray();
      badMagic[0] ^= 0xFF;
      var magicResult = target.RestoreBinarySnapshot(badMagic);
      await Assert.That(magicResult.Failed).IsTrue();

      var stillPresent = (await target.InspectAsync(sentinel)).Success!;
      await Assert.That(stillPresent.Count).IsEqualTo(1);

      var okRestore = target.RestoreBinarySnapshot(snapshotBytes);
      await Assert.That(okRestore.IsSuccess).IsTrue();
      await Assert.That((await target.InspectAsync(r1)).Success!.Count).IsEqualTo(1);
      await Assert.That((await target.InspectAsync(r2)).Success!.Count).IsEqualTo(1);
      await Assert.That((await target.InspectAsync(r1)).Success![0].FencingToken).IsEqualTo(g1.FencingToken);
   }

   [Test]
   public async Task DisposedStoreReturnsStoreDisposedAcrossAllOperations()
   {
      var store = new InMemoryLeaseStore();
      var res = LeaseResource.Global("disposed");
      await store.DisposeAsync();
      await store.DisposeAsync();

      await Assert.That((await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(5)))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.RenewAsync(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ReleaseAsync(res, "l", new FencingToken(1UL))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.UpgradeAsync(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.DowngradeAsync(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.InspectAsync(res)).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ListActiveAsync()).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ListByOwnerAsync("o")).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ForceRevokeAsync(res)).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.RevokeByOwnerAsync("o")).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.PurgeExpiredAsync()).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
   }

   [Test]
   public async Task AcquireWithMaxValueTtlSaturatesExpiryWithoutOverflow()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var res = LeaseResource.Global("saturate");

      var grant = store.TryAcquire(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o", "l", TimeSpan.MaxValue));

      await Assert.That(grant.IsSuccess).IsTrue();
      await Assert.That(grant.Success.ExpiresAtUtc).IsEqualTo(DateTimeOffset.MaxValue);
   }
}
