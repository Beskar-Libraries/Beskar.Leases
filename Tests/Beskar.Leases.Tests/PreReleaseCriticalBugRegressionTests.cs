using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Storage;
using Beskar.Leases.Tests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Tests;

public sealed class PreReleaseCriticalBugRegressionTests
{
   [Test]
   public async Task LeaseHandleCancelsLostTokenOnGrantedDurationWhenServerClockIsAhead()
   {
      var baseTime = new DateTimeOffset(2026, 7, 1, 12, 0, 0, TimeSpan.Zero);
      var serverClock = new FakeTimeProvider(baseTime.AddSeconds(60));
      var clientClock = new FakeTimeProvider(baseTime);

      await using var serverStore = new InMemoryLeaseStore(timeProvider: serverClock);
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("skew-ahead-node")
         .UseStore(serverStore, ownsStore: false)
         .UseTimeProvider(clientClock)
         .WithDefaultTtl(TimeSpan.FromSeconds(10))
         .WithExpirySafetyMargin(TimeSpan.FromSeconds(2))
         .WithAutoRenew(false)
         .Build();

      await using var lease = (await mgr.AcquireGlobalAsync("skew-ahead")).Success!;
      var lostToken = lease.LostToken;

      await Assert.That(lease.IsLost).IsFalse();
      await Assert.That(lease.RemainingTime).IsLessThanOrEqualTo(TimeSpan.FromSeconds(8));

      clientClock.Advance(TimeSpan.FromSeconds(8));
      serverClock.Advance(TimeSpan.FromSeconds(8));

      await Assert.That(lostToken.IsCancellationRequested).IsTrue();
      await Assert.That(lease.IsLost).IsTrue();
   }

   [Test]
   public async Task LeaseHandleStaysAliveWhenServerClockIsBehindClientClock()
   {
      var baseTime = new DateTimeOffset(2026, 7, 1, 12, 0, 0, TimeSpan.Zero);
      var serverClock = new FakeTimeProvider(baseTime.AddSeconds(-60));
      var clientClock = new FakeTimeProvider(baseTime);

      await using var serverStore = new InMemoryLeaseStore(timeProvider: serverClock);
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("skew-behind-node")
         .UseStore(serverStore, ownsStore: false)
         .UseTimeProvider(clientClock)
         .WithDefaultTtl(TimeSpan.FromSeconds(10))
         .WithExpirySafetyMargin(TimeSpan.FromSeconds(2))
         .WithAutoRenew(false)
         .Build();

      await using var lease = (await mgr.AcquireGlobalAsync("skew-behind")).Success!;

      await Assert.That(lease.IsLost).IsFalse();
      await Assert.That(lease.LostToken.IsCancellationRequested).IsFalse();
      await Assert.That(lease.RemainingTime).IsEqualTo(TimeSpan.FromSeconds(8));

      clientClock.Advance(TimeSpan.FromSeconds(7));
      serverClock.Advance(TimeSpan.FromSeconds(7));

      await Assert.That(lease.IsLost).IsFalse();
      await Assert.That(lease.LostToken.IsCancellationRequested).IsFalse();

      clientClock.Advance(TimeSpan.FromSeconds(1));
      serverClock.Advance(TimeSpan.FromSeconds(1));

      await Assert.That(lease.IsLost).IsTrue();
      await Assert.That(lease.LostToken.IsCancellationRequested).IsTrue();
   }

   [Test]
   public async Task AllowReentryPreventsConcurrentSiblingTasksFromViolatingExclusiveExclusion()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("reentry-sibling-node")
         .UseStore(store, ownsStore: false)
         .WithAutoRenew(false)
         .Build();

      var seedRes = LeaseResource.Global("reentry-seed");

      await using (var seed = (await mgr.AcquireReentrantAsync(seedRes)).Success!)
      {
         await Assert.That(seed.IsLost).IsFalse();
      }

      var sharedRes = LeaseResource.Global("reentry-shared-exclusive");
      var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var allowFirstExit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var activeInCritical = 0;
      var maxConcurrent = 0;

      async Task WorkerOneAsync()
      {
         await using var handle = (await mgr.AcquireReentrantAsync(sharedRes, LeaseMode.Exclusive, new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5)))).Success!;
         var count = Interlocked.Increment(ref activeInCritical);

         if (count > Volatile.Read(ref maxConcurrent))
         {
            Interlocked.Exchange(ref maxConcurrent, count);
         }

         firstEntered.TrySetResult();
         await allowFirstExit.Task.ConfigureAwait(false);
         Interlocked.Decrement(ref activeInCritical);
      }

      async Task WorkerTwoAsync()
      {
         await firstEntered.Task.ConfigureAwait(false);
         secondStarted.TrySetResult();

         var immediate = await mgr.TryAcquireAsync(sharedRes, LeaseMode.Exclusive, 1, new LeaseAcquireOptions(AllowReentry: true));

         if (immediate.IsSuccess)
         {
            var count = Interlocked.Increment(ref activeInCritical);

            if (count > Volatile.Read(ref maxConcurrent))
            {
               Interlocked.Exchange(ref maxConcurrent, count);
            }

            await immediate.Success!.DisposeAsync();
            Interlocked.Decrement(ref activeInCritical);
            return;
         }

         await Assert.That(immediate.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
         allowFirstExit.TrySetResult();

         await using var handle = (await mgr.AcquireReentrantAsync(sharedRes, LeaseMode.Exclusive, new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5)))).Success!;
         var afterCount = Interlocked.Increment(ref activeInCritical);

         if (afterCount > Volatile.Read(ref maxConcurrent))
         {
            Interlocked.Exchange(ref maxConcurrent, afterCount);
         }

         Interlocked.Decrement(ref activeInCritical);
      }

      var t1 = WorkerOneAsync();
      var t2 = WorkerTwoAsync();

      await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
      allowFirstExit.TrySetResult();
      await Task.WhenAll(t1, t2).WaitAsync(TimeSpan.FromSeconds(5));

      await Assert.That(maxConcurrent).IsEqualTo(1);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task AllowReentryRejectsSemaphoreReenteringExclusiveAndReplacesLostEntry()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 7, 2, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("reentry-edge")
         .UseStore(store, ownsStore: false)
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(5))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("reentry-sem-and-lost");
      var outer = (await mgr.AcquireReentrantAsync(res)).Success!;

      var semReentry = await mgr.TryAcquireAsync(res, LeaseMode.Semaphore, 2, new LeaseAcquireOptions(AllowReentry: true));
      await Assert.That(semReentry.Failed).IsTrue();
      await Assert.That(semReentry.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);

      clock.Advance(TimeSpan.FromSeconds(6));
      await Assert.That(outer.IsLost).IsTrue();

      await using var fresh = (await mgr.AcquireReentrantAsync(res)).Success!;
      await using var nested = (await mgr.TryAcquireAsync(res, LeaseMode.Exclusive, 1, new LeaseAcquireOptions(AllowReentry: true))).Success!;

      await Assert.That(nested.FencingToken).IsEqualTo(fresh.FencingToken);
      await outer.DisposeAsync();
   }

   [Test]
   public async Task LeaderElectionDisposeDoesNotReleaseLeaseBeforeCallbackFinishesUnwinding()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgrA = LeaseManager.CreateBuilder().WithOwnerId("leader-a").UseStore(store, ownsStore: false).WithAutoRenew(false).Build();
      await using var mgrB = LeaseManager.CreateBuilder().WithOwnerId("leader-b").UseStore(store, ownsStore: false).WithAutoRenew(false).Build();

      var res = LeaseResource.Global("leader-dispose-split-brain");
      var opts = new LeaderElectionOptions
      {
         LeaseDuration = TimeSpan.FromSeconds(30),
         RetryInterval = TimeSpan.FromMilliseconds(15)
      };

      var electionA = mgrA.CreateLeaderElection(res, opts);
      await using var electionB = mgrB.CreateLeaderElection(res, opts);

      var aLeading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var aCancelObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var allowACleanupFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var bLeading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var activeLeaders = 0;
      var maxConcurrentLeaders = 0;

      using var ctsB = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      var runA = electionA.RunWhileLeaderAsync(async (_, leaderCt) =>
      {
         var count = Interlocked.Increment(ref activeLeaders);

         if (count > Volatile.Read(ref maxConcurrentLeaders))
         {
            Interlocked.Exchange(ref maxConcurrentLeaders, count);
         }

         aLeading.TrySetResult();

         try
         {
            await Task.Delay(Timeout.InfiniteTimeSpan, leaderCt).ConfigureAwait(false);
         }
         catch (OperationCanceledException)
         {
            aCancelObserved.TrySetResult();
            await allowACleanupFinish.Task.ConfigureAwait(false);
         }
         finally
         {
            Interlocked.Decrement(ref activeLeaders);
         }
      }, CancellationToken.None);

      await aLeading.Task.WaitAsync(TimeSpan.FromSeconds(2));

      var runB = electionB.RunWhileLeaderAsync(async (_, _) =>
      {
         var count = Interlocked.Increment(ref activeLeaders);

         if (count > Volatile.Read(ref maxConcurrentLeaders))
         {
            Interlocked.Exchange(ref maxConcurrentLeaders, count);
         }

         bLeading.TrySetResult();
         await ctsB.CancelAsync().ConfigureAwait(false);
         Interlocked.Decrement(ref activeLeaders);
      }, ctsB.Token);

      var disposeTask = electionA.DisposeAsync().AsTask();
      await aCancelObserved.Task.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(disposeTask.IsCompleted).IsFalse();
      await Assert.That(electionB.IsLeader).IsFalse();
      await Assert.That(store.ActiveHolderCount).IsEqualTo(1);

      allowACleanupFinish.TrySetResult();

      await disposeTask.WaitAsync(TimeSpan.FromSeconds(2));
      await runA.WaitAsync(TimeSpan.FromSeconds(2));
      await bLeading.Task.WaitAsync(TimeSpan.FromSeconds(2));
      await runB.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(maxConcurrentLeaders).IsEqualTo(1);
   }

   [Test]
   public async Task InMemorySnapshotRestorePreservesEvictedFencingFloorMonotonicity()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 7, 3, 0, 0, 0, TimeSpan.Zero));
      await using var original = new InMemoryLeaseStore(new InMemoryLeaseStoreOptions { MaxTrackedResources = 1, ShardCount = 1 }, clock);

      var k1 = LeaseResource.Global("evict-snap-1");
      var k2 = LeaseResource.Global("evict-snap-2");
      var highestToken = FencingToken.Zero;

      for (var i = 0; i < 5; i++)
      {
         var g = original.TryAcquire(new LeaseAcquireRequest(k1, LeaseMode.Exclusive, "o", $"l-{i}", TimeSpan.FromSeconds(10))).Success;
         highestToken = g.FencingToken;
         original.Release(k1, g.LeaseId, g.FencingToken);
      }

      var g2 = original.TryAcquire(new LeaseAcquireRequest(k2, LeaseMode.Exclusive, "o", "l-evict", TimeSpan.FromSeconds(10))).Success;
      original.Release(k2, g2.LeaseId, g2.FencingToken);

      using var snap = original.ExportBinarySnapshot();

      await using var restored = new InMemoryLeaseStore(new InMemoryLeaseStoreOptions { MaxTrackedResources = 4, ShardCount = 4 }, clock);
      var restoreRes = restored.RestoreBinarySnapshot(snap.Span);
      await Assert.That(restoreRes.IsSuccess).IsTrue();

      var reacquired = restored.TryAcquire(new LeaseAcquireRequest(k1, LeaseMode.Exclusive, "o", "l-after", TimeSpan.FromSeconds(10)));
      await Assert.That(reacquired.IsSuccess).IsTrue();
      await Assert.That(reacquired.Success.FencingToken).IsGreaterThan(highestToken);
   }

   [Test]
   public async Task HeartbeatRenewsBeforeHardDeadlineWhenSafetyMarginExceedsRemainingRatio()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 7, 4, 0, 0, 0, TimeSpan.Zero));
      await using var inner = new InMemoryLeaseStore(timeProvider: clock);
      var renewCount = 0;
      var firstRenewDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var secondRenewDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      await using var store = new DelayingLeaseStore(inner)
      {
         OnRenewAsync = _ =>
         {
            var count = Interlocked.Increment(ref renewCount);

            if (count == 1)
            {
               firstRenewDone.TrySetResult();
            }
            else if (count == 2)
            {
               secondRenewDone.TrySetResult();
            }

            return Task.CompletedTask;
         }
      };

      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("margin-hb")
         .UseStore(store, ownsStore: false)
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(10))
         .WithAutoRenew(true, renewRatio: 0.6)
         .WithExpirySafetyMargin(TimeSpan.FromSeconds(4))
         .Build();

      await using var lease = (await mgr.AcquireGlobalAsync("large-margin")).Success!;

      clock.Advance(TimeSpan.FromSeconds(4));
      await firstRenewDone.Task.WaitAsync(TimeSpan.FromSeconds(2));
      await Assert.That(lease.IsLost).IsFalse();

      clock.Advance(TimeSpan.FromSeconds(4));
      await secondRenewDone.Task.WaitAsync(TimeSpan.FromSeconds(2));
      await Assert.That(lease.IsLost).IsFalse();
      await Assert.That(lease.LostToken.IsCancellationRequested).IsFalse();
      await Assert.That(Volatile.Read(ref renewCount)).IsGreaterThanOrEqualTo(2);
   }

   [Test]
   public async Task DisposeReleasesStoreLockAfterCanceledExplicitReleaseAsync()
   {
      await using var inner = new InMemoryLeaseStore();
      var releaseStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var blockFirstRelease = 1;

      await using var store = new DelayingLeaseStore(inner)
      {
         OnReleaseAsync = async ct =>
         {
            if (Interlocked.Exchange(ref blockFirstRelease, 0) == 1)
            {
               releaseStarted.TrySetResult();
               await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
            }
         }
      };

      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("cancel-rel")
         .UseStore(store, ownsStore: false)
         .WithAutoRenew(false)
         .Build();

      var lease = (await mgr.AcquireGlobalAsync("cancel-release-key")).Success!;
      using var cts = new CancellationTokenSource();

      var releaseTask = lease.ReleaseAsync(cts.Token).AsTask();
      await releaseStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
      await cts.CancelAsync();

      await Assert.That(async () => await releaseTask).Throws<OperationCanceledException>();
      await Assert.That(inner.ActiveHolderCount).IsEqualTo(1);

      await lease.DisposeAsync();
      await Assert.That(inner.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task AcquireWaitLoopHandlesThrowingAndFastFailingNotificationBusWithoutSpinning()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 7, 5, 0, 0, 0, TimeSpan.Zero));
      await using var inner = new InMemoryLeaseStore(timeProvider: clock);
      var nonWaitable = new NonWaitableStoreWrapper(inner);
      var throwingBus = new FailingNotificationBus { ThrowOnWait = true };

      await using var holderMgr = LeaseManager.CreateBuilder()
         .WithOwnerId("holder")
         .UseStore(inner, ownsStore: false)
         .UseTimeProvider(clock)
         .WithAutoRenew(false)
         .Build();

      await using var waiterMgr = LeaseManager.CreateBuilder()
         .WithOwnerId("waiter")
         .UseStore(nonWaitable, ownsStore: false)
         .UseNotificationBus(throwingBus, ownsBus: false)
         .UseTimeProvider(clock)
         .WithPolling(TimeSpan.FromMilliseconds(25), TimeSpan.FromMilliseconds(50))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("bus-resilience");
      await using var held = (await holderMgr.AcquireAsync(res)).Success!;

      var pending = waiterMgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromMilliseconds(100))).AsTask();

      for (var step = 0; step < 5; step++)
      {
         await Task.Yield();
         clock.Advance(TimeSpan.FromMilliseconds(25));
      }

      var result = await pending.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.Timeout);
      await Assert.That(nonWaitable.TryAcquireCalls).IsLessThanOrEqualTo(8);
   }

   [Test]
   public async Task AcquireWaitLoopBacksOffWhenNotificationBusReturnsFalseImmediately()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 7, 5, 1, 0, 0, TimeSpan.Zero));
      await using var inner = new InMemoryLeaseStore(timeProvider: clock);
      var nonWaitable = new NonWaitableStoreWrapper(inner);
      var fastFalseBus = new FailingNotificationBus { ThrowOnWait = false };

      await using var holderMgr = LeaseManager.CreateBuilder()
         .WithOwnerId("holder-spin")
         .UseStore(inner, ownsStore: false)
         .UseTimeProvider(clock)
         .WithAutoRenew(false)
         .Build();

      await using var waiterMgr = LeaseManager.CreateBuilder()
         .WithOwnerId("waiter-spin")
         .UseStore(nonWaitable, ownsStore: false)
         .UseNotificationBus(fastFalseBus, ownsBus: false)
         .UseTimeProvider(clock)
         .WithPolling(TimeSpan.FromMilliseconds(25), TimeSpan.FromMilliseconds(50))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("bus-fast-false-spin");
      await using var held = (await holderMgr.AcquireAsync(res)).Success!;

      using var guardCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(150));
      var pending = waiterMgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromMilliseconds(100)), ct: guardCts.Token).AsTask();

      for (var step = 0; step < 5; step++)
      {
         await Task.Delay(5);
         clock.Advance(TimeSpan.FromMilliseconds(25));
      }

      var result = await pending.WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.Timeout);
      await Assert.That(nonWaitable.TryAcquireCalls).IsLessThanOrEqualTo(8);
   }

   [Test]
   public async Task DistributedBarrierDoesNotEmitSpuriousLossEventsWhenPhaseExpires()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 7, 6, 0, 0, 0, TimeSpan.Zero));
      await using var store = new InMemoryLeaseStore(timeProvider: clock);
      var observerA = new RecordingLeaseObserver();
      var observerB = new RecordingLeaseObserver();

      await using var mgrA = LeaseManager.CreateBuilder().WithOwnerId("bar-a").UseStore(store, ownsStore: false).UseTimeProvider(clock).AddObserver(observerA).WithAutoRenew(false).Build();
      await using var mgrB = LeaseManager.CreateBuilder().WithOwnerId("bar-b").UseStore(store, ownsStore: false).UseTimeProvider(clock).AddObserver(observerB).WithAutoRenew(false).Build();

      var barrierA = mgrA.CreateBarrier("clean-phase", 2, TimeSpan.FromMilliseconds(5));
      var barrierB = mgrB.CreateBarrier("clean-phase", 2, TimeSpan.FromMilliseconds(5));

      var tA = barrierA.ArriveAndWaitAsync(1, TimeSpan.FromSeconds(5)).AsTask();
      var tB = barrierB.ArriveAndWaitAsync(1, TimeSpan.FromSeconds(5)).AsTask();

      clock.Advance(TimeSpan.FromMilliseconds(10));
      var results = await Task.WhenAll(tA, tB).WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(results[0].IsSuccess).IsTrue();
      await Assert.That(results[1].IsSuccess).IsTrue();

      clock.Advance(TimeSpan.FromSeconds(30));

      await Assert.That(observerA.CountKind(LeaseEventKind.Lost)).IsEqualTo(0);
      await Assert.That(observerB.CountKind(LeaseEventKind.Lost)).IsEqualTo(0);
   }

   [Test]
   public async Task LeaderElectionDisposeFromInsideLeadingCallbackDoesNotDeadlock()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("leader-self-dispose")
         .UseStore(store, ownsStore: false)
         .WithDefaultTtl(TimeSpan.FromSeconds(10))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("leader-self-dispose-lock");
      var opts = new LeaderElectionOptions
      {
         LeaseDuration = TimeSpan.FromSeconds(5),
         RetryInterval = TimeSpan.FromMilliseconds(10)
      };

      var runner = mgr.CreateLeaderElection(res, opts);
      var completed = false;

      await runner.RunWhileLeaderAsync(async (lease, ct) =>
      {
         await runner.DisposeAsync();
         await Assert.That(ct.IsCancellationRequested).IsTrue();
         await Assert.That(store.ActiveHolderCount).IsEqualTo(1);
         completed = true;
      }).WaitAsync(TimeSpan.FromSeconds(2));

      await Assert.That(completed).IsTrue();
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task CanceledMidFlightAcquireCompensatesCommittedServerLeaseWithoutLeaking()
   {
      await using var inner = new InMemoryLeaseStore();
      var acquiredOnServer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      await using var store = new DelayingLeaseStore(inner)
      {
         OnAfterAcquireAsync = async ct =>
         {
            acquiredOnServer.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
         }
      };

      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("cancel-acq")
         .UseStore(store, ownsStore: false)
         .WithDefaultTtl(TimeSpan.FromSeconds(30))
         .WithAutoRenew(false)
         .Build();

      using var cts = new CancellationTokenSource();
      var acquireTask = mgr.AcquireGlobalAsync("midflight-cancel-acq", ct: cts.Token).AsTask();
      await acquiredOnServer.Task.WaitAsync(TimeSpan.FromSeconds(2));
      await cts.CancelAsync();

      await Assert.That(async () => await acquireTask).Throws<OperationCanceledException>();
      await Assert.That(inner.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task CanceledMidFlightUpgradeStillReleasesUpgradedServerLeaseOnDispose()
   {
      await using var inner = new InMemoryLeaseStore();
      var upgradedOnServer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      await using var store = new DelayingLeaseStore(inner)
      {
         OnAfterUpgradeAsync = async ct =>
         {
            upgradedOnServer.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
         }
      };

      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("cancel-up")
         .UseStore(store, ownsStore: false)
         .WithDefaultTtl(TimeSpan.FromSeconds(30))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Table("public", "midflight-cancel-upgrade");
      var lease = (await mgr.AcquireAsync(res, LeaseMode.Read)).Success!;

      using var cts = new CancellationTokenSource();
      var upgradeTask = lease.UpgradeToWriteAsync(ct: cts.Token).AsTask();
      await upgradedOnServer.Task.WaitAsync(TimeSpan.FromSeconds(2));
      await cts.CancelAsync();

      await Assert.That(async () => await upgradeTask).Throws<OperationCanceledException>();

      await lease.DisposeAsync();
      await Assert.That(inner.ActiveHolderCount).IsEqualTo(0);
   }
}
