using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.DependencyInjection;
using Beskar.Leases.Execution;
using Beskar.Leases.Storage;
using Beskar.Leases.Tests.Support;
using Beskar.Memory.Writers;
using Microsoft.Extensions.DependencyInjection;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Tests;

public sealed class LeaseReliabilityAndLifecycleTests
{
   [Test]
   public async Task LostTokenCancelsOnExpiryWhenAutoRenewIsDisabled()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero));
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("no-renew")
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(10))
         .WithExpirySafetyMargin(TimeSpan.FromSeconds(2))
         .WithAutoRenew(false)
         .Build();

      await using var lease = (await mgr.AcquireGlobalAsync("manual-ttl")).Success!;
      var lostToken = lease.LostToken;

      await Assert.That(lostToken.IsCancellationRequested).IsFalse();

      clock.Advance(TimeSpan.FromSeconds(7));
      await Assert.That(lostToken.IsCancellationRequested).IsFalse();

      clock.Advance(TimeSpan.FromSeconds(1));
      await Assert.That(lostToken.IsCancellationRequested).IsTrue();
      await Assert.That(lease.IsLost).IsTrue();
   }

   [Test]
   public async Task LostTokenCancelsOnExpiryForSubEightyMillisecondTtl()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero));
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("short-ttl")
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromMilliseconds(40))
         .WithAutoRenew(true)
         .Build();

      await using var lease = (await mgr.AcquireGlobalAsync("fast-expiry")).Success!;
      var lostToken = lease.LostToken;

      await Assert.That(lostToken.IsCancellationRequested).IsFalse();

      clock.Advance(TimeSpan.FromMilliseconds(40));
      await Assert.That(lostToken.IsCancellationRequested).IsTrue();
      await Assert.That(lease.IsLost).IsTrue();
   }

   [Test]
   public async Task LostTokenCancelsWhenHeartbeatRenewalStallsPastHardDeadline()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 2, 0, 0, 0, TimeSpan.Zero));
      await using var inner = new InMemoryLeaseStore(timeProvider: clock);
      var renewEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var releaseStall = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      await using var stallingStore = new DelayingLeaseStore(inner)
      {
         OnRenewAsync = async ct =>
         {
            renewEntered.TrySetResult();
            await releaseStall.Task.WaitAsync(ct).ConfigureAwait(false);
         }
      };

      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("stalled-hb")
         .UseStore(stallingStore)
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(10))
         .WithAutoRenew(true, renewRatio: 0.4)
         .WithExpirySafetyMargin(TimeSpan.FromSeconds(1))
         .Build();

      await using var lease = (await mgr.AcquireGlobalAsync("stalled-key")).Success!;
      var lostToken = lease.LostToken;

      clock.Advance(TimeSpan.FromSeconds(4));
      await renewEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(lostToken.IsCancellationRequested).IsFalse();

      clock.Advance(TimeSpan.FromSeconds(5));
      await Assert.That(lostToken.IsCancellationRequested).IsTrue();
      await Assert.That(lease.IsLost).IsTrue();

      releaseStall.TrySetResult();
   }

   [Test]
   public async Task ConcurrentHeartbeatAndUpgradePreserveLiveUpgradedLease()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 3, 0, 0, 0, TimeSpan.Zero));
      await using var inner = new InMemoryLeaseStore(timeProvider: clock);
      var upgradeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var allowUpgradeFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var renewCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      await using var store = new DelayingLeaseStore(inner)
      {
         OnUpgradeAsync = async _ =>
         {
            upgradeEntered.TrySetResult();
            await allowUpgradeFinish.Task.ConfigureAwait(false);
         },
         OnRenewAsync = _ =>
         {
            renewCompleted.TrySetResult();
            return Task.CompletedTask;
         }
      };

      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("hb-upgrade")
         .UseStore(store)
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(10))
         .WithAutoRenew(true, renewRatio: 0.4)
         .Build();

      var res = LeaseResource.Table("public", "accounts");
      await using var lease = (await mgr.AcquireAsync(res, LeaseMode.Read)).Success!;

      var upgradeTask = lease.UpgradeToWriteAsync().AsTask();
      await upgradeEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

      clock.Advance(TimeSpan.FromSeconds(4));
      allowUpgradeFinish.TrySetResult();

      var upgradeResult = await upgradeTask;
      await renewCompleted.Task.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(upgradeResult.IsSuccess).IsTrue();
      await Assert.That(lease.Mode).IsEqualTo(LeaseMode.Exclusive);
      await Assert.That(lease.IsLost).IsFalse();
      await Assert.That(lease.LostToken.IsCancellationRequested).IsFalse();
   }

   [Test]
   public async Task DisposeAfterClientSideLossReleasesRemainingServerHoldAndDrainsSafely()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 4, 0, 0, 0, TimeSpan.Zero));
      await using var inner = new InMemoryLeaseStore(timeProvider: clock);
      await using var store = new DelayingLeaseStore(inner)
      {
         FailNextRenewWithStoreUnavailable = true
      };

      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("client-loss")
         .UseStore(store)
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(30))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("release-after-loss");
      var lease = (await mgr.AcquireAsync(res)).Success!;

      var failedRenew = await lease.RenewAsync();
      await Assert.That(failedRenew.Failed).IsTrue();
      await Assert.That(failedRenew.Error.Code).IsEqualTo(LeaseErrorCode.StoreUnavailable);
      await Assert.That(lease.IsLost).IsTrue();
      await Assert.That(inner.ActiveHolderCount).IsEqualTo(1);

      await lease.DisposeAsync();

      await Assert.That(inner.ActiveHolderCount).IsEqualTo(0);
      await Assert.That(lease.LostToken.IsCancellationRequested).IsTrue();
   }

   [Test]
   public async Task RestartedManagersWithSameOwnerIdAndMaxLengthOwnerIdGenerateDistinctLeaseIds()
   {
      await using var store = new InMemoryLeaseStore();
      var maxLengthOwner = new string('w', LeaseValidation.MaxIdentifierLength);

      await using var mgr1 = LeaseManager.CreateBuilder()
         .WithOwnerId(maxLengthOwner)
         .UseStore(store)
         .WithAutoRenew(false)
         .Build();

      await using var mgr2 = LeaseManager.CreateBuilder()
         .WithOwnerId(maxLengthOwner)
         .UseStore(store)
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("shared-read");
      await using var first = (await mgr1.AcquireAsync(res, LeaseMode.Read)).Success!;
      await using var second = (await mgr2.AcquireAsync(res, LeaseMode.Read)).Success!;

      await Assert.That(first.OwnerId).IsEqualTo(maxLengthOwner);
      await Assert.That(first.LeaseId.Length).IsLessThanOrEqualTo(LeaseValidation.MaxIdentifierLength);
      await Assert.That(first.LeaseId).IsNotEqualTo(second.LeaseId);
      await Assert.That((await store.InspectAsync(res)).Success!.Count).IsEqualTo(2);
   }

   [Test]
   public async Task MaxTrackedResourcesReclaimsIdleKeysWhilePreservingMonotonicFencing()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 5, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(new InMemoryLeaseStoreOptions { MaxTrackedResources = 2, ShardCount = 1 }, clock);

      var k1 = LeaseResource.Global("cap-1");
      var k2 = LeaseResource.Global("cap-2");
      var k3 = LeaseResource.Global("cap-3");

      var g1 = store.TryAcquire(new LeaseAcquireRequest(k1, LeaseMode.Exclusive, "o", "l1", TimeSpan.FromSeconds(5))).Success;
      var g2 = store.TryAcquire(new LeaseAcquireRequest(k2, LeaseMode.Exclusive, "o", "l2", TimeSpan.FromSeconds(5))).Success;
      var blocked = store.TryAcquire(new LeaseAcquireRequest(k3, LeaseMode.Exclusive, "o", "l3", TimeSpan.FromSeconds(5)));

      await Assert.That(blocked.Failed).IsTrue();
      await Assert.That(blocked.Error.Code).IsEqualTo(LeaseErrorCode.StoreUnavailable);

      store.Release(k1, g1.LeaseId, g1.FencingToken);
      store.Release(k2, g2.LeaseId, g2.FencingToken);

      var g3 = store.TryAcquire(new LeaseAcquireRequest(k3, LeaseMode.Exclusive, "o", "l3", TimeSpan.FromSeconds(5)));
      await Assert.That(g3.IsSuccess).IsTrue();
      await Assert.That(g3.Success.FencingToken).IsGreaterThan(g1.FencingToken);

      store.Release(k3, g3.Success.LeaseId, g3.Success.FencingToken);
      var k1Again = store.TryAcquire(new LeaseAcquireRequest(k1, LeaseMode.Exclusive, "o", "l4", TimeSpan.FromSeconds(5)));
      await Assert.That(k1Again.IsSuccess).IsTrue();
      await Assert.That(k1Again.Success.FencingToken).IsGreaterThan(g1.FencingToken);
   }

   [Test]
   public async Task RestoreBinarySnapshotRejectsOutOfRangeTicksInvalidTokensDuplicatesAndIncompatibleModes()
   {
      await using var store = new InMemoryLeaseStore();
      var validNow = DateTimeOffset.UtcNow.UtcTicks;
      var validExp = validNow + TimeSpan.FromMinutes(1).Ticks;

      var badTicksPayload = BuildSingleHolderSnapshot(LeaseResource.Global("bad-ticks"), 5UL, LeaseMode.Exclusive, 1UL, -5L, validExp, 1, "ok");
      var badTokenPayload = BuildSingleHolderSnapshot(LeaseResource.Global("bad-token"), 1UL, LeaseMode.Exclusive, 5UL, validNow, validExp, 1, "ok");
      var zeroTokenPayload = BuildSingleHolderSnapshot(LeaseResource.Global("zero-token"), 5UL, LeaseMode.Exclusive, 0UL, validNow, validExp, 1, "ok");
      var badCapPayload = BuildSingleHolderSnapshot(LeaseResource.Global("bad-cap"), 5UL, LeaseMode.Semaphore, 1UL, validNow, validExp, 0, "ok");
      var badMetaPayload = BuildSingleHolderSnapshot(LeaseResource.Global("bad-meta"), 5UL, LeaseMode.Exclusive, 1UL, validNow, validExp, 1, new string('m', LeaseValidation.MaxMetadataLength + 1));
      var doubleExclusivePayload = BuildTwoExclusiveHoldersSnapshot(LeaseResource.Global("dup-ex"), validNow, validExp);
      var duplicateResourcePayload = BuildDuplicateResourceSnapshot(LeaseResource.Global("dup-res"), validNow, validExp);

      await Assert.That(store.RestoreBinarySnapshot(badTicksPayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(store.RestoreBinarySnapshot(badTokenPayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(store.RestoreBinarySnapshot(zeroTokenPayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(store.RestoreBinarySnapshot(badCapPayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(store.RestoreBinarySnapshot(badMetaPayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(store.RestoreBinarySnapshot(doubleExclusivePayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(store.RestoreBinarySnapshot(duplicateResourcePayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   public async Task ExpiredHoldersAreRejectedOnReleaseAndExcludedFromRevokeCounts()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 6, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);

      var r1 = LeaseResource.Global("exp-rel");
      var r2 = LeaseResource.Global("exp-force");
      var r3 = LeaseResource.Global("exp-owner");

      var g1 = store.TryAcquire(new LeaseAcquireRequest(r1, LeaseMode.Exclusive, "o1", "l1", TimeSpan.FromSeconds(5))).Success;
      _ = store.TryAcquire(new LeaseAcquireRequest(r2, LeaseMode.Exclusive, "o2", "l2", TimeSpan.FromSeconds(5))).Success;
      _ = store.TryAcquire(new LeaseAcquireRequest(r3, LeaseMode.Exclusive, "o3", "l3", TimeSpan.FromSeconds(5))).Success;

      clock.Advance(TimeSpan.FromSeconds(10));

      var releaseExpired = store.Release(r1, g1.LeaseId, g1.FencingToken);
      var forceRevokeExpired = store.ForceRevoke(r2);
      var ownerRevokeExpired = store.RevokeByOwner("o3");

      await Assert.That(releaseExpired.Failed).IsTrue();
      await Assert.That(releaseExpired.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(forceRevokeExpired.Success).IsEqualTo(0);
      await Assert.That(ownerRevokeExpired.Success!.Count).IsEqualTo(0);
   }

   [Test]
   public async Task SemaphoreConcurrencyEnforcesMinimumCapAcrossAllActiveHolders()
   {
      await using var store = new InMemoryLeaseStore();
      var res = LeaseResource.Global("min-cap-sem");

      var first = store.TryAcquire(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o1", "l1", TimeSpan.FromSeconds(30), 5));
      var second = store.TryAcquire(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o2", "l2", TimeSpan.FromSeconds(30), 2));
      var third = store.TryAcquire(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o3", "l3", TimeSpan.FromSeconds(30), 5));

      await Assert.That(first.IsSuccess).IsTrue();
      await Assert.That(second.IsSuccess).IsTrue();
      await Assert.That(third.Failed).IsTrue();
      await Assert.That(third.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
   }

   [Test]
   public async Task ReentrantHandleBlocksNestedDowngradeAndDisposesRootOnRelease()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("reentry-safe").UseStore(store).WithAutoRenew(false).Build();
      var res = LeaseResource.Global("reentry-downgrade");

      var outer = (await mgr.AcquireReentrantAsync(res)).Success!;
      var inner = (await mgr.AcquireReentrantAsync(res)).Success!;

      var blockedDowngrade = await inner.DowngradeToReadAsync();
      await Assert.That(blockedDowngrade.Failed).IsTrue();
      await Assert.That(blockedDowngrade.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);
      await Assert.That(outer.Mode).IsEqualTo(LeaseMode.Exclusive);

      await inner.DisposeAsync();
      var releaseOuter = await outer.ReleaseAsync();
      await outer.DisposeAsync();

      await Assert.That(releaseOuter.IsSuccess).IsTrue();
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task AcquireAllEnforcesSharedDeadlineRollsBackOnMidBatchLossAndAllowsDisposedLostTokenRead()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 7, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      await using var mgrA = LeaseManager.CreateBuilder()
         .WithOwnerId("batch-a")
         .UseStore(store)
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromMilliseconds(80))
         .WithAutoRenew(false)
         .Build();
      await using var mgrB = LeaseManager.CreateBuilder()
         .WithOwnerId("batch-b")
         .UseStore(store)
         .UseTimeProvider(clock)
         .WithAutoRenew(false)
         .Build();

      var r1 = LeaseResource.Entity("acc", "1");
      var r2 = LeaseResource.Entity("acc", "2");

      var multi = (await mgrA.AcquireAllAsync([r1, r2])).Success!;
      await multi.DisposeAsync();

      await Assert.That(multi.IsLost).IsTrue();
      await Assert.That(multi.LostToken.IsCancellationRequested).IsTrue();

      await using var blocker = (await mgrB.AcquireAsync(r2)).Success!;
      var pending = mgrA.AcquireAllAsync([r1, r2], new LeaseAcquireOptions(Ttl: TimeSpan.FromMilliseconds(50), AcquireTimeout: TimeSpan.FromSeconds(5))).AsTask();

      await Task.Delay(20);
      clock.Advance(TimeSpan.FromMilliseconds(60));

      var batchResult = await pending;
      await Assert.That(batchResult.Failed).IsTrue();
      await Assert.That(batchResult.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That((await store.InspectAsync(r1)).Success!.Count).IsEqualTo(0);
   }

   [Test]
   public async Task LeaderElectionStopsOnDisposeHandlesStandbyCancellationAndValidatesOptions()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("el-node").UseStore(store).WithAutoRenew(false).Build();
      var res = LeaseResource.Global("el-stop");

      await Assert.That(() => mgr.CreateLeaderElection(res, new LeaderElectionOptions { LeaseDuration = TimeSpan.Zero })).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => mgr.CreateLeaderElection(res, new LeaderElectionOptions { RetryInterval = TimeSpan.Zero })).Throws<ArgumentOutOfRangeException>();

      var elected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var election = mgr.CreateLeaderElection(res, new LeaderElectionOptions
      {
         LeaseDuration = TimeSpan.FromSeconds(5),
         RetryInterval = TimeSpan.FromMilliseconds(15)
      });

      var runCount = 0;
      var runTask = election.RunWhileLeaderAsync(async (_, leaderCt) =>
      {
         Interlocked.Increment(ref runCount);
         elected.TrySetResult();
         await Task.Delay(TimeSpan.FromSeconds(10), leaderCt);
      }, CancellationToken.None);

      await elected.Task.WaitAsync(TimeSpan.FromSeconds(2));
      await election.DisposeAsync();
      await runTask.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(runCount).IsEqualTo(1);
      await Assert.That(election.IsLeader).IsFalse();
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);

      await using var holder = (await mgr.AcquireAsync(res)).Success!;
      await using var standby = mgr.CreateLeaderElection(res, new LeaderElectionOptions
      {
         LeaseDuration = TimeSpan.FromSeconds(5),
         RetryInterval = TimeSpan.FromMilliseconds(50)
      });

      using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(30));
      await standby.RunWhileLeaderAsync((_, _) => Task.CompletedTask, cts.Token);
   }

   [Test]
   public async Task DistributedBarrierValidatesNameAndHandlesLatePollingViaTrippedSentinel()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 6, 8, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      await using var mgrA = LeaseManager.CreateBuilder().WithOwnerId("b-a").UseStore(store).UseTimeProvider(clock).WithAutoRenew(false).Build();
      await using var mgrB = LeaseManager.CreateBuilder().WithOwnerId("b-b").UseStore(store).UseTimeProvider(clock).WithAutoRenew(false).Build();

      await Assert.That(() => mgrA.CreateBarrier("bad:name", 2)).Throws<ArgumentException>();
      await Assert.That(() => mgrA.CreateBarrier(new string('n', 249), 2)).Throws<ArgumentException>();

      var barrierA = mgrA.CreateBarrier("deploy-wave", 2, TimeSpan.FromMilliseconds(5));
      var barrierB = mgrB.CreateBarrier("deploy-wave", 2, TimeSpan.FromMilliseconds(5));

      var taskA = barrierA.ArriveAndWaitAsync(phase: 1, TimeSpan.FromSeconds(5)).AsTask();
      var taskB = barrierB.ArriveAndWaitAsync(phase: 1, TimeSpan.FromSeconds(5)).AsTask();

      var resB = await taskB.WaitAsync(TimeSpan.FromSeconds(2));
      await mgrB.ForceRevokeAsync(LeaseResource.Custom("barrier.deploy-wave", "phase.1.arrivals"));
      clock.Advance(TimeSpan.FromMilliseconds(10));
      var resA = await taskA.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(resA.IsSuccess).IsTrue();
      await Assert.That(resB.IsSuccess).IsTrue();
   }

   [Test]
   public async Task AcquireValidatesExplicitTtlTimeoutAndHandlesMaxValueAndInfiniteTimeout()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("opt-check").UseStore(store).WithAutoRenew(false).Build();
      var res = LeaseResource.Global("opt-res");

      var zeroTtl = await mgr.TryAcquireAsync(res, options: new LeaseAcquireOptions(Ttl: TimeSpan.Zero));
      var negativeTtl = await mgr.AcquireAsync(res, options: new LeaseAcquireOptions(Ttl: TimeSpan.FromSeconds(-1)));
      var negativeTimeout = await mgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(-2)));

      await Assert.That(zeroTtl.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(negativeTtl.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(negativeTimeout.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);

      var held = (await mgr.AcquireAsync(res)).Success!;
      var waiterMax = mgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.MaxValue)).AsTask();
      await held.DisposeAsync();
      await using var acquiredAfterMax = (await waiterMax).Success!;

      var waiterInfinite = mgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: Timeout.InfiniteTimeSpan)).AsTask();
      await acquiredAfterMax.DisposeAsync();
      await using var acquiredAfterInfinite = (await waiterInfinite).Success!;

      await Assert.That(acquiredAfterInfinite.FencingToken).IsGreaterThan(acquiredAfterMax.FencingToken);

      var builder = LeaseManager.CreateBuilder();
      await Assert.That(() => builder.WithOwnerId(new string('o', 129))).Throws<ArgumentException>();
      await Assert.That(() => builder.WithDefaultTtl(TimeSpan.Zero)).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => builder.WithDefaultAcquireTimeout(TimeSpan.FromSeconds(-2))).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => builder.WithAutoRenew(true, double.NaN)).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => builder.WithExpirySafetyMargin(TimeSpan.FromSeconds(-1))).Throws<ArgumentOutOfRangeException>();
      await Assert.That(() => builder.WithPolling(TimeSpan.Zero)).Throws<ArgumentOutOfRangeException>();
   }

   [Test]
   public async Task RevokeByOwnerRecordsEvictedTargetOwnerIdOnLeaseEvent()
   {
      var observer = new RecordingLeaseObserver();
      await using var store = new InMemoryLeaseStore();
      await using var victim = LeaseManager.CreateBuilder().WithOwnerId("crashed-pod-7").UseStore(store).WithAutoRenew(false).Build();
      await using var admin = LeaseManager.CreateBuilder().WithOwnerId("admin-node").UseStore(store).WithAutoRenew(false).AddObserver(observer).Build();

      var res = LeaseResource.Entity("job", "42");
      _ = (await victim.AcquireAsync(res)).Success!;

      var revoked = await admin.RevokeByOwnerAsync("crashed-pod-7");

      await Assert.That(revoked.IsSuccess).IsTrue();
      await Assert.That(revoked.Success).IsEqualTo(1);
      await Assert.That(observer.Events.Count).IsEqualTo(1);
      await Assert.That(observer.Events[0].Kind).IsEqualTo(LeaseEventKind.OwnerRevoked);
      await Assert.That(observer.Events[0].OwnerId).IsEqualTo("admin-node");
      await Assert.That(observer.Events[0].TargetOwnerId).IsEqualTo("crashed-pod-7");
   }

   [Test]
   public async Task DependencyInjectionAndStandaloneRespectStoreBusAndObserverOwnership()
   {
      await using var externalStore = new InMemoryLeaseStore();
      var externalBus = new SpyNotificationBus();
      var externalObserver = new DisposableTrackingObserver();
      var ownedObserver = new DisposableTrackingObserver();

      var services = new ServiceCollection();
      services.AddBeskarLeases(b => b
         .WithOwnerId("ownership-di")
         .UseStore(externalStore, ownsStore: false)
         .UseNotificationBus(externalBus, ownsBus: false)
         .AddObserver(externalObserver, ownsObserver: false)
         .AddObserver(ownedObserver, ownsObserver: true));

      await using (var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true }))
      {
         var mgr = provider.GetRequiredService<ILeaseManager>();
         await using var lease = (await mgr.AcquireGlobalAsync("di-own")).Success!;
      }

      await Assert.That((await externalStore.InspectAsync(LeaseResource.Global("di-own"))).IsSuccess).IsTrue();
      await Assert.That(externalBus.DisposedCount).IsEqualTo(0);
      await Assert.That(externalObserver.DisposedCount).IsEqualTo(0);
      await Assert.That(ownedObserver.DisposedCount).IsEqualTo(1);

      var standaloneOwnedObserver = new DisposableTrackingObserver();
      var standaloneExternalObserver = new DisposableTrackingObserver();

      await using (var standalone = LeaseManager.CreateBuilder()
         .WithOwnerId("ownership-standalone")
         .UseStore(externalStore, ownsStore: false)
         .AddObserver(standaloneExternalObserver, ownsObserver: false)
         .AddObserver(_ => standaloneOwnedObserver)
         .Build())
      {
         await using var lease = (await standalone.AcquireGlobalAsync("st-own")).Success!;
      }

      await Assert.That(standaloneExternalObserver.DisposedCount).IsEqualTo(0);
      await Assert.That(standaloneOwnedObserver.DisposedCount).IsEqualTo(1);
   }

   private static byte[] BuildSingleHolderSnapshot(
      LeaseResource resource,
      ulong lastToken,
      LeaseMode mode,
      ulong holderToken,
      long acquiredTicks,
      long expiresTicks,
      int maxConc,
      string? metadata)
   {
      Span<byte> initial = stackalloc byte[512];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteBytes("BSKL"u8);
         writer.WriteByte(1);
         writer.WriteLittleEndian(1);
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         writer.WriteLittleEndian(lastToken);
         writer.WriteLittleEndian(1);
         LeaseBinaryCodec.WriteUtf8String(ref writer, "owner");
         LeaseBinaryCodec.WriteUtf8String(ref writer, "lease-1");
         writer.WriteByte((byte)mode);
         writer.WriteLittleEndian(holderToken);
         writer.WriteLittleEndian(acquiredTicks);
         writer.WriteLittleEndian(expiresTicks);
         writer.WriteLittleEndian(maxConc);
         LeaseBinaryCodec.WriteUtf8String(ref writer, metadata);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   private static byte[] BuildTwoExclusiveHoldersSnapshot(LeaseResource resource, long acquiredTicks, long expiresTicks)
   {
      Span<byte> initial = stackalloc byte[512];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteBytes("BSKL"u8);
         writer.WriteByte(1);
         writer.WriteLittleEndian(1);
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         writer.WriteLittleEndian(2UL);
         writer.WriteLittleEndian(2);

         for (var i = 1; i <= 2; i++)
         {
            LeaseBinaryCodec.WriteUtf8String(ref writer, "owner");
            LeaseBinaryCodec.WriteUtf8String(ref writer, $"lease-{i.ToString(CultureInfo.InvariantCulture)}");
            writer.WriteByte((byte)LeaseMode.Exclusive);
            writer.WriteLittleEndian((ulong)i);
            writer.WriteLittleEndian(acquiredTicks);
            writer.WriteLittleEndian(expiresTicks);
            writer.WriteLittleEndian(1);
            LeaseBinaryCodec.WriteUtf8String(ref writer, null);
         }

         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   private static byte[] BuildDuplicateResourceSnapshot(LeaseResource resource, long acquiredTicks, long expiresTicks)
   {
      Span<byte> initial = stackalloc byte[512];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteBytes("BSKL"u8);
         writer.WriteByte(1);
         writer.WriteLittleEndian(2);

         for (var i = 1; i <= 2; i++)
         {
            LeaseBinaryCodec.WriteResource(ref writer, resource);
            writer.WriteLittleEndian((ulong)i);
            writer.WriteLittleEndian(1);
            LeaseBinaryCodec.WriteUtf8String(ref writer, "owner");
            LeaseBinaryCodec.WriteUtf8String(ref writer, $"lease-{i.ToString(CultureInfo.InvariantCulture)}");
            writer.WriteByte((byte)LeaseMode.Exclusive);
            writer.WriteLittleEndian((ulong)i);
            writer.WriteLittleEndian(acquiredTicks);
            writer.WriteLittleEndian(expiresTicks);
            writer.WriteLittleEndian(1);
            LeaseBinaryCodec.WriteUtf8String(ref writer, null);
         }

         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }
}
