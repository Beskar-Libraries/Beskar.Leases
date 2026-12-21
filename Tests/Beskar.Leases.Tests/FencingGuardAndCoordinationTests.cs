using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using Beskar.Leases.Storage;
using Beskar.Leases.Tests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Tests;

public sealed class FencingGuardAndCoordinationTests
{
   [Test]
   public async Task FencingGuardRejectsZeroAcceptsMonotonicAndRejectsStaleTokens()
   {
      var guard = new FencingGuard();
      var res = LeaseResource.Entity("order", "ord-1");

      await Assert.That(guard.GetHighWaterMark(res)).IsEqualTo(FencingToken.Zero);
      await Assert.That(guard.TryAccept(res, FencingToken.Zero)).IsFalse();
      await Assert.That(guard.TryAdvanceStrict(res, FencingToken.Zero)).IsFalse();
      await Assert.That(guard.TrackedCount).IsEqualTo(0);

      await Assert.That(guard.TryAccept(res, new FencingToken(5UL))).IsTrue();
      await Assert.That(guard.TrackedCount).IsEqualTo(1);
      await Assert.That(guard.GetHighWaterMark(res)).IsEqualTo(new FencingToken(5UL));

      await Assert.That(guard.TryAccept(res, new FencingToken(5UL))).IsTrue();
      await Assert.That(guard.TryAdvanceStrict(res, new FencingToken(5UL))).IsFalse();
      await Assert.That(guard.TryAccept(res, new FencingToken(4UL))).IsFalse();
      await Assert.That(guard.TryAdvanceStrict(res, new FencingToken(4UL))).IsFalse();
      await Assert.That(guard.TryAdvanceStrict(res, new FencingToken(6UL))).IsTrue();
      await Assert.That(guard.GetHighWaterMark(res)).IsEqualTo(new FencingToken(6UL));

      await Assert.That(guard.TryRemove(res)).IsTrue();
      await Assert.That(guard.TryRemove(res)).IsFalse();
      await Assert.That(guard.TrackedCount).IsEqualTo(0);
      await Assert.That(guard.TryAccept(res, new FencingToken(1UL))).IsTrue();
   }

   [Test]
   [MatrixDataSource]
   public async Task FencingGuardTryAcceptAndTryAdvanceStrictBehaveAccuratelyAcrossTokenPairs(
      [Matrix(1UL, 5UL, 100UL, 1000UL)] ulong first,
      [Matrix(0UL, 1UL, 5UL, 50UL, 100UL, 1000UL, 5000UL)] ulong second)
   {
      var acceptGuard = new FencingGuard();
      var strictGuard = new FencingGuard();
      var res = LeaseResource.Global("pair");

      await Assert.That(acceptGuard.TryAccept(res, new FencingToken(first))).IsTrue();
      await Assert.That(strictGuard.TryAdvanceStrict(res, new FencingToken(first))).IsTrue();

      var acceptSecond = acceptGuard.TryAccept(res, new FencingToken(second));
      var strictSecond = strictGuard.TryAdvanceStrict(res, new FencingToken(second));

      await Assert.That(acceptSecond).IsEqualTo(second >= first);
      await Assert.That(strictSecond).IsEqualTo(second > first);
   }

   [Test]
   public async Task LeaderElectionElectsSingleLeaderAndFailsOverWithHigherFencingToken()
   {
      await using var store = new InMemoryLeaseStore();
      var observerA = new RecordingLeaseObserver();
      var observerB = new RecordingLeaseObserver();

      await using var mgrA = LeaseManager.CreateBuilder().WithOwnerId("leader-a").UseStore(store).WithAutoRenew(false).AddObserver(observerA).Build();
      await using var mgrB = LeaseManager.CreateBuilder().WithOwnerId("leader-b").UseStore(store).WithAutoRenew(false).AddObserver(observerB).Build();

      var res = LeaseResource.Global("election-primary");
      var opts = new LeaderElectionOptions
      {
         LeaseDuration = TimeSpan.FromSeconds(5),
         RetryInterval = TimeSpan.FromMilliseconds(15),
         Metadata = "zone=eu"
      };

      await using var electionA = mgrA.CreateLeaderElection(res, opts);
      await using var electionB = mgrB.CreateLeaderElection(res, opts);

      var tokenA = FencingToken.Zero;
      var tokenB = FencingToken.Zero;
      var aLeading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var releaseA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var bLeading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      using var ctsA = new CancellationTokenSource(TimeSpan.FromSeconds(5));
      using var ctsB = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      var taskA = electionA.RunWhileLeaderAsync(async (lease, _) =>
      {
         tokenA = lease.FencingToken;
         aLeading.TrySetResult();
         await releaseA.Task;
         await ctsA.CancelAsync();
      }, ctsA.Token);

      await aLeading.Task;
      await Assert.That(electionA.IsLeader).IsTrue();
      await Assert.That(electionA.CurrentLease).IsNotNull();

      var taskB = electionB.RunWhileLeaderAsync(async (lease, _) =>
      {
         tokenB = lease.FencingToken;
         bLeading.TrySetResult();
         await ctsB.CancelAsync();
      }, ctsB.Token);

      await Task.Delay(25);
      await Assert.That(electionB.IsLeader).IsFalse();

      releaseA.TrySetResult();
      await bLeading.Task;
      await Task.WhenAll(taskA, taskB);

      await Assert.That(tokenA.IsValid).IsTrue();
      await Assert.That(tokenB).IsGreaterThan(tokenA);
      await Assert.That(observerA.CountKind(LeaseEventKind.LeaderElected)).IsEqualTo(1);
      await Assert.That(observerA.CountKind(LeaseEventKind.LeaderSteppedDown)).IsEqualTo(1);
      await Assert.That(observerB.CountKind(LeaseEventKind.LeaderElected)).IsEqualTo(1);
      await Assert.That(observerB.CountKind(LeaseEventKind.LeaderSteppedDown)).IsEqualTo(1);
      await Assert.That(electionA.IsLeader).IsFalse();
      await Assert.That(electionB.IsLeader).IsFalse();
   }

   [Test]
   public async Task LeaderElectionAbortsCallbackImmediatelyWhenLeadershipIsForceRevoked()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("leader-revoked")
         .UseStore(store)
         .WithDefaultTtl(TimeSpan.FromMilliseconds(160))
         .WithAutoRenew(true, renewRatio: 0.35)
         .WithExpirySafetyMargin(TimeSpan.FromMilliseconds(20))
         .Build();

      var res = LeaseResource.Global("election-revoke");
      await using var election = mgr.CreateLeaderElection(res, new LeaderElectionOptions
      {
         LeaseDuration = TimeSpan.FromMilliseconds(160),
         RetryInterval = TimeSpan.FromMilliseconds(15)
      });

      var elected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var callbackCancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

      var runTask = election.RunWhileLeaderAsync(async (_, leaderCt) =>
      {
         elected.TrySetResult();

         try
         {
            await Task.Delay(TimeSpan.FromSeconds(10), leaderCt);
            callbackCancelled.TrySetResult(false);
         }
         catch (OperationCanceledException)
         {
            callbackCancelled.TrySetResult(true);
            await cts.CancelAsync();
         }
      }, cts.Token);

      await elected.Task;
      await mgr.ForceRevokeAsync(res);

      var wasCancelled = await callbackCancelled.Task;
      await runTask;

      await Assert.That(wasCancelled).IsTrue();
   }

   [Test]
   [Arguments(1)]
   [Arguments(2)]
   [Arguments(3)]
   [Arguments(5)]
   public async Task DistributedBarrierSynchronizesAllParticipantsAcrossMultiplePhases(int participantCount)
   {
      await using var store = new InMemoryLeaseStore();
      var managers = new List<LeaseManager>(participantCount);

      try
      {
         for (var i = 0; i < participantCount; i++)
         {
            managers.Add(LeaseManager.CreateBuilder()
               .WithOwnerId($"p-{i.ToString(CultureInfo.InvariantCulture)}")
               .UseStore(store)
               .WithAutoRenew(false)
               .Build());
         }

         var barrierName = $"wave-{participantCount.ToString(CultureInfo.InvariantCulture)}";

         for (var phase = 1; phase <= 2; phase++)
         {
            var currentPhase = phase;
            var tasks = new Task<FencingToken>[participantCount];

            for (var i = 0; i < participantCount; i++)
            {
               var barrier = managers[i].CreateBarrier(barrierName, participantCount, TimeSpan.FromMilliseconds(5));
               tasks[i] = Task.Run(async () =>
               {
                  var res = await barrier.ArriveAndWaitAsync(currentPhase, TimeSpan.FromSeconds(5));
                  await Assert.That(res.IsSuccess).IsTrue();
                  return res.Success;
               });
            }

            var tokens = await Task.WhenAll(tasks);
            await Assert.That(tokens.Distinct().Count()).IsEqualTo(participantCount);
         }
      }
      finally
      {
         for (var i = 0; i < managers.Count; i++)
         {
            await managers[i].DisposeAsync();
         }
      }
   }

   [Test]
   public async Task DistributedBarrierTimesOutAndCleansUpArrivalSlotOnTimeoutAndCancellation()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("solo").UseStore(store).WithAutoRenew(false).Build();
      var barrier = mgr.CreateBarrier("incomplete-wave", participantCount: 3, TimeSpan.FromMilliseconds(5));

      var timedOut = await barrier.ArriveAndWaitAsync(phase: 1, TimeSpan.FromMilliseconds(30));
      await Assert.That(timedOut.Failed).IsTrue();
      await Assert.That(timedOut.Error.Code).IsEqualTo(LeaseErrorCode.Timeout);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);

      using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(25));
      await Assert.That(async () => await barrier.ArriveAndWaitAsync(phase: 2, TimeSpan.FromSeconds(5), cts.Token))
         .Throws<OperationCanceledException>();
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   [Arguments(0)]
   [Arguments(-1)]
   [Arguments(-10)]
   public async Task DistributedBarrierRejectsInvalidParticipantCountsAndNegativeTimeout(int invalidParticipants)
   {
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("guard").WithAutoRenew(false).Build();

      await Assert.That(() => mgr.CreateBarrier("bad", invalidParticipants)).Throws<ArgumentOutOfRangeException>();

      var validBarrier = mgr.CreateBarrier("ok", 2);
      var badTimeout = await validBarrier.ArriveAndWaitAsync(1, TimeSpan.Zero);
      await Assert.That(badTimeout.Failed).IsTrue();
      await Assert.That(badTimeout.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
   }
}
