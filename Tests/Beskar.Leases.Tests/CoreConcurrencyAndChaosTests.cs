using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using Beskar.Leases.Storage;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Tests;

public sealed class CoreConcurrencyAndChaosTests
{
   [Test]
   [Arguments(4, 25)]
   [Arguments(8, 30)]
   [Arguments(16, 20)]
   public async Task ParallelExclusiveAcquisitionsNeverOverlapAndStrictlyIncreaseFencingTokens(int workerCount, int iterationsPerWorker)
   {
      await using var store = new InMemoryLeaseStore();
      var guard = new FencingGuard();
      var resource = LeaseResource.Global($"stress-ex-{workerCount.ToString(CultureInfo.InvariantCulture)}");
      var activeInCriticalSection = 0;
      var maxObservedActive = 0;
      var totalCompleted = 0;
      var staleRejections = 0;

      var tasks = new Task[workerCount];

      for (var w = 0; w < workerCount; w++)
      {
         var workerId = $"w-{w.ToString(CultureInfo.InvariantCulture)}";
         tasks[w] = Task.Run(async () =>
         {
            await using var mgr = LeaseManager.CreateBuilder().WithOwnerId(workerId).UseStore(store).WithAutoRenew(false).Build();

            for (var i = 0; i < iterationsPerWorker; i++)
            {
               await using var lease = (await mgr.AcquireAsync(resource, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(10)))).Success!;
               var nowActive = Interlocked.Increment(ref activeInCriticalSection);
               UpdateMax(ref maxObservedActive, nowActive);

               if (!guard.TryAdvanceStrict(resource, lease.FencingToken))
               {
                  Interlocked.Increment(ref staleRejections);
               }

               Interlocked.Increment(ref totalCompleted);
               Interlocked.Decrement(ref activeInCriticalSection);
            }
         });
      }

      await Task.WhenAll(tasks);

      await Assert.That(maxObservedActive).IsEqualTo(1);
      await Assert.That(staleRejections).IsEqualTo(0);
      await Assert.That(totalCompleted).IsEqualTo(workerCount * iterationsPerWorker);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   [Arguments(2, 12)]
   [Arguments(4, 16)]
   [Arguments(6, 18)]
   public async Task ParallelCountingSemaphoreNeverExceedsMaxConcurrency(int maxConcurrency, int workerCount)
   {
      await using var store = new InMemoryLeaseStore();
      var resource = LeaseResource.Global($"stress-sem-{maxConcurrency.ToString(CultureInfo.InvariantCulture)}");
      var currentHolders = 0;
      var peakHolders = 0;
      var totalAcquires = 0;

      var tasks = new Task[workerCount];

      for (var w = 0; w < workerCount; w++)
      {
         var id = $"sem-w-{w.ToString(CultureInfo.InvariantCulture)}";
         tasks[w] = Task.Run(async () =>
         {
            await using var mgr = LeaseManager.CreateBuilder().WithOwnerId(id).UseStore(store).WithAutoRenew(false).Build();

            for (var i = 0; i < 15; i++)
            {
               await using var permit = (await mgr.AcquireSemaphoreAsync(resource, maxConcurrency, new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(10)))).Success!;
               var now = Interlocked.Increment(ref currentHolders);
               UpdateMax(ref peakHolders, now);
               await Task.Yield();
               Interlocked.Increment(ref totalAcquires);
               Interlocked.Decrement(ref currentHolders);
            }
         });
      }

      await Task.WhenAll(tasks);

      await Assert.That(peakHolders).IsLessThanOrEqualTo(maxConcurrency);
      await Assert.That(totalAcquires).IsEqualTo(workerCount * 15);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task ParallelReaderWriterWorkloadMaintainsStrictReaderWriterMutualExclusion()
   {
      await using var store = new InMemoryLeaseStore();
      var resource = LeaseResource.Table("public", "stress_rw");
      var activeReaders = 0;
      var activeWriters = 0;
      var invariantViolations = 0;

      var tasks = new Task[12];

      for (var w = 0; w < tasks.Length; w++)
      {
         var isWriter = w % 3 == 0;
         var workerId = $"rw-{w.ToString(CultureInfo.InvariantCulture)}";

         tasks[w] = Task.Run(async () =>
         {
            await using var mgr = LeaseManager.CreateBuilder().WithOwnerId(workerId).UseStore(store).WithAutoRenew(false).Build();

            for (var i = 0; i < 20; i++)
            {
               var mode = isWriter ? LeaseMode.Exclusive : LeaseMode.Read;
               await using var lease = (await mgr.AcquireAsync(resource, mode, 1, new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(10)))).Success!;

               if (isWriter)
               {
                  var writersNow = Interlocked.Increment(ref activeWriters);

                  if (writersNow != 1 || Volatile.Read(ref activeReaders) != 0)
                  {
                     Interlocked.Increment(ref invariantViolations);
                  }

                  await Task.Yield();
                  Interlocked.Decrement(ref activeWriters);
               }
               else
               {
                  Interlocked.Increment(ref activeReaders);

                  if (Volatile.Read(ref activeWriters) != 0)
                  {
                     Interlocked.Increment(ref invariantViolations);
                  }

                  await Task.Yield();
                  Interlocked.Decrement(ref activeReaders);
               }
            }
         });
      }

      await Task.WhenAll(tasks);

      await Assert.That(invariantViolations).IsEqualTo(0);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   [Arguments(4, 20)]
   [Arguments(8, 15)]
   public async Task ParallelInvertedOrderMultiLocksNeverDeadlock(int workerCount, int iterations)
   {
      await using var store = new InMemoryLeaseStore();
      LeaseResource[] resources =
      [
         LeaseResource.Entity("acc", "a"),
         LeaseResource.Entity("acc", "b"),
         LeaseResource.Entity("acc", "c"),
         LeaseResource.Entity("acc", "d")
      ];

      var tasks = new Task[workerCount];

      for (var w = 0; w < workerCount; w++)
      {
         var workerIndex = w;
         tasks[w] = Task.Run(async () =>
         {
            await using var mgr = LeaseManager.CreateBuilder().WithOwnerId($"multi-{workerIndex.ToString(CultureInfo.InvariantCulture)}").UseStore(store).WithAutoRenew(false).Build();
            var rng = new Random(1000 + workerIndex);

            for (var i = 0; i < iterations; i++)
            {
               var first = resources[rng.Next(resources.Length)];
               var second = resources[rng.Next(resources.Length)];
               await using var batch = (await mgr.AcquireAllAsync([first, second], new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(10)))).Success!;
               await Task.Yield();
            }
         });
      }

      await Task.WhenAll(tasks);

      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task ParallelFencingGuardAcceptAndAdvanceStayMonotonicAcrossThreads()
   {
      var guard = new FencingGuard();
      var resource = LeaseResource.Global("fence-stress");
      var tasks = new Task[8];
      var nextToken = 0L;

      for (var t = 0; t < tasks.Length; t++)
      {
         tasks[t] = Task.Run(() =>
         {
            for (var i = 0; i < 500; i++)
            {
               var candidate = (ulong)Interlocked.Increment(ref nextToken);
               _ = guard.TryAccept(resource, new FencingToken(candidate));
            }
         });
      }

      await Task.WhenAll(tasks);

      await Assert.That(guard.GetHighWaterMark(resource).Value).IsEqualTo(4000UL);
      await Assert.That(guard.TryAccept(resource, new FencingToken(3999UL))).IsFalse();
      await Assert.That(guard.TryAccept(resource, new FencingToken(4000UL))).IsTrue();
      await Assert.That(guard.TryAdvanceStrict(resource, new FencingToken(4001UL))).IsTrue();
   }

   [Test]
   public async Task ConcurrentForceRevokeAndDisposeNeverThrowsOrCorruptsStore()
   {
      await using var store = new InMemoryLeaseStore();
      var resource = LeaseResource.Global("revoke-race");
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("chaos-owner").UseStore(store).WithAutoRenew(false).Build();

      var tasks = new Task[10];

      for (var t = 0; t < tasks.Length; t++)
      {
         var idx = t;
         tasks[t] = Task.Run(async () =>
         {
            for (var i = 0; i < 40; i++)
            {
               if (idx % 2 == 0)
               {
                  var acq = await mgr.TryAcquireAsync(resource);

                  if (acq.IsSuccess)
                  {
                     await Task.Yield();
                     await acq.Success!.DisposeAsync();
                  }
               }
               else if (idx % 3 == 0)
               {
                  _ = await mgr.ForceRevokeAsync(resource);
               }
               else
               {
                  _ = await mgr.RevokeByOwnerAsync("chaos-owner");
               }
            }
         });
      }

      await Task.WhenAll(tasks);

      var finalAcquire = await mgr.TryAcquireAsync(resource);
      await Assert.That(finalAcquire.IsSuccess).IsTrue();
      await finalAcquire.Success!.DisposeAsync();
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   private static void UpdateMax(ref int target, int candidate)
   {
      while (true)
      {
         var current = Volatile.Read(ref target);

         if (candidate <= current)
         {
            return;
         }

         if (Interlocked.CompareExchange(ref target, candidate, current) == current)
         {
            return;
         }
      }
   }
}
