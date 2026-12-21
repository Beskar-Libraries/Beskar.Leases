using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.DependencyInjection;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using Beskar.Leases.Storage;
using Beskar.Leases.Tests.Support;
using Microsoft.Extensions.DependencyInjection;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Tests;

public sealed class LeaseManagerTests
{
   [Test]
   public async Task AcquireWaitsUntilHolderReleasesAndWakesImmediately()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgrA = LeaseManager.CreateBuilder().WithOwnerId("a").UseStore(store).WithAutoRenew(false).Build();
      await using var mgrB = LeaseManager.CreateBuilder().WithOwnerId("b").UseStore(store).WithAutoRenew(false).Build();
      var res = LeaseResource.Global("wait-handoff");

      var leaseA = (await mgrA.AcquireAsync(res)).Success!;
      var waiterB = mgrB.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5))).AsTask();

      await leaseA.DisposeAsync();
      await using var leaseB = (await waiterB).Success!;

      await Assert.That(leaseB.FencingToken).IsGreaterThan(leaseA.FencingToken);
      await Assert.That(leaseB.OwnerId).IsEqualTo("b");
   }

   [Test]
   public async Task AcquireWakesUpWhenCrashedHolderExpiresWithoutExplicitRelease()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgrA = LeaseManager.CreateBuilder().WithOwnerId("crashed-a").UseStore(store).WithAutoRenew(false).Build();
      await using var mgrB = LeaseManager.CreateBuilder()
         .WithOwnerId("waiter-b")
         .UseStore(store)
         .WithPolling(TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(40))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("silent-expiry");
      var leaseA = (await mgrA.AcquireAsync(res, options: new LeaseAcquireOptions(Ttl: TimeSpan.FromMilliseconds(60)))).Success!;
      await using var leaseB = (await mgrB.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5)))).Success!;

      await Assert.That(leaseB.FencingToken).IsGreaterThan(leaseA.FencingToken);
      await Assert.That(leaseB.OwnerId).IsEqualTo("waiter-b");
   }

   [Test]
   public async Task AcquireReturnsTimeoutWhenHeldPastAcquireTimeout()
   {
      await using var store = new InMemoryLeaseStore();
      var observer = new RecordingLeaseObserver();
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("timeout-node")
         .UseStore(store)
         .WithAutoRenew(false)
         .AddObserver(observer)
         .Build();

      var res = LeaseResource.Global("timeout-key");
      await using var held = (await mgr.AcquireAsync(res)).Success!;
      var timedOut = await mgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromMilliseconds(25)));

      await Assert.That(timedOut.Failed).IsTrue();
      await Assert.That(timedOut.Error.Code).IsEqualTo(LeaseErrorCode.Timeout);
      await Assert.That(observer.CountKind(LeaseEventKind.TimedOut)).IsEqualTo(1);
   }

   [Test]
   public async Task AcquireRespectsCancellationTokenImmediately()
   {
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("cancel-node").WithAutoRenew(false).Build();
      var res = LeaseResource.Global("cancel-key");
      await using var held = (await mgr.AcquireAsync(res)).Success!;
      using var cts = new CancellationTokenSource();
      await cts.CancelAsync();

      await Assert.That(async () => await mgr.AcquireAsync(res, ct: cts.Token)).Throws<OperationCanceledException>();
      await Assert.That(async () => await mgr.TryAcquireAsync(res, ct: cts.Token)).Throws<OperationCanceledException>();
   }

   [Test]
   public async Task ReentrantFlowAllowsNestedExclusiveAndReadWhileIsolatingSiblingTasks()
   {
      var observer = new RecordingLeaseObserver();
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("reentrant-node")
         .WithAutoRenew(false)
         .AddObserver(observer)
         .Build();

      var res = LeaseResource.Entity("account", "acc-1");
      var opts = new LeaseAcquireOptions(AllowReentry: true);

      await using (var outer = (await mgr.AcquireReentrantAsync(res)).Success!)
      {
         await using (var innerExclusive = (await mgr.AcquireAsync(res, LeaseMode.Exclusive, 1, opts)).Success!)
         {
            await using var innerRead = (await mgr.AcquireAsync(res, LeaseMode.Read, 1, opts)).Success!;

            await Assert.That(innerExclusive.FencingToken).IsEqualTo(outer.FencingToken);
            await Assert.That(innerRead.FencingToken).IsEqualTo(outer.FencingToken);
            await Assert.That(observer.CountKind(LeaseEventKind.Reentered)).IsEqualTo(2);
         }

         var stillHeld = await mgr.TryAcquireAsync(res);
         await Assert.That(stillHeld.Failed).IsTrue();
         await Assert.That(stillHeld.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      }

      var afterOuterDispose = await mgr.TryAcquireAsync(res);
      await Assert.That(afterOuterDispose.IsSuccess).IsTrue();
      await afterOuterDispose.Success!.DisposeAsync();
   }

   [Test]
   public async Task ReentrantReadDoesNotSilentlyEscalateToExclusive()
   {
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("rw-reentry").WithAutoRenew(false).Build();
      var res = LeaseResource.Table("public", "items");
      var opts = new LeaseAcquireOptions(AllowReentry: true, AcquireTimeout: TimeSpan.FromMilliseconds(20));

      await using var outerRead = (await mgr.AcquireReentrantAsync(res, LeaseMode.Read)).Success!;
      await using var nestedRead = (await mgr.AcquireReentrantAsync(res, LeaseMode.Read)).Success!;
      var writeAttempt = await mgr.TryAcquireAsync(res, LeaseMode.Exclusive, 1, opts);

      await Assert.That(nestedRead.FencingToken).IsEqualTo(outerRead.FencingToken);
      await Assert.That(writeAttempt.Failed).IsTrue();
      await Assert.That(writeAttempt.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
   }

   [Test]
   public async Task AcquireAllDeduplicatesSortsCanonicallyAndRollsBackOnMidBatchFailure()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgrA = LeaseManager.CreateBuilder().WithOwnerId("a").UseStore(store).WithAutoRenew(false).Build();
      await using var mgrB = LeaseManager.CreateBuilder().WithOwnerId("b").UseStore(store).WithAutoRenew(false).Build();

      var r1 = LeaseResource.Entity("item", "1");
      var r2 = LeaseResource.Entity("item", "2");
      var r3 = LeaseResource.Entity("item", "3");

      var emptyResult = await mgrA.AcquireAllAsync([]);
      await Assert.That(emptyResult.Failed).IsTrue();
      await Assert.That(emptyResult.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);

      await using (var blocker = (await mgrB.AcquireAsync(r3)).Success!)
      {
         var failedBatch = await mgrA.AcquireAllAsync([r3, r1, r2, r1], new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromMilliseconds(20)));
         await Assert.That(failedBatch.Failed).IsTrue();
         await Assert.That(failedBatch.Error.Code).IsEqualTo(LeaseErrorCode.Timeout);
         await Assert.That((await store.InspectAsync(r1)).Success!.Count).IsEqualTo(0);
         await Assert.That((await store.InspectAsync(r2)).Success!.Count).IsEqualTo(0);
      }

      await using (var batch = (await mgrA.AcquireAllAsync([r3, r1, r2, r1])).Success!)
      {
         await Assert.That(batch.Leases.Count).IsEqualTo(3);
         await Assert.That(batch.Leases[0].Resource).IsEqualTo(r1);
         await Assert.That(batch.Leases[1].Resource).IsEqualTo(r2);
         await Assert.That(batch.Leases[2].Resource).IsEqualTo(r3);
         await Assert.That(batch.IsLost).IsFalse();
      }

      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task AutoRenewExtendsLeaseAndCancelsLostTokenAfterForceRevoke()
   {
      await using var store = new InMemoryLeaseStore();
      var observer = new RecordingLeaseObserver();
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("heartbeat-node")
         .UseStore(store)
         .WithDefaultTtl(TimeSpan.FromMilliseconds(160))
         .WithAutoRenew(true, renewRatio: 0.35)
         .WithExpirySafetyMargin(TimeSpan.FromMilliseconds(20))
         .AddObserver(observer)
         .Build();

      var res = LeaseResource.Global("heartbeat-res");
      await using var lease = (await mgr.AcquireAsync(res)).Success!;
      var initialExpiry = lease.ExpiresAtUtc;

      var deadline = Environment.TickCount64 + 2_000;

      while (lease.ExpiresAtUtc <= initialExpiry && Environment.TickCount64 < deadline)
      {
         await Task.Delay(15);
      }

      await Assert.That(lease.ExpiresAtUtc).IsGreaterThan(initialExpiry);
      await Assert.That(observer.CountKind(LeaseEventKind.Renewed)).IsGreaterThanOrEqualTo(1);

      await mgr.ForceRevokeAsync(res);

      var lostDeadline = Environment.TickCount64 + 2_000;

      while (!lease.LostToken.IsCancellationRequested && Environment.TickCount64 < lostDeadline)
      {
         await Task.Delay(15);
      }

      await Assert.That(lease.LostToken.IsCancellationRequested).IsTrue();
      await Assert.That(lease.IsLost).IsTrue();
   }

   [Test]
   public async Task HandleRemainingTimeAndIsExpiringSoonRespondToClockAndSafetyMargin()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 8, 1, 0, 0, 0, TimeSpan.Zero));
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("clock-node")
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(10))
         .WithExpirySafetyMargin(TimeSpan.FromSeconds(2))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("expiry-margin");
      await using var lease = (await mgr.AcquireAsync(res)).Success!;

      await Assert.That(lease.RemainingTime).IsEqualTo(TimeSpan.FromSeconds(8));
      await Assert.That(lease.IsExpiringSoon(TimeSpan.FromSeconds(3))).IsFalse();
      await Assert.That(lease.IsLost).IsFalse();

      clock.Advance(TimeSpan.FromSeconds(6));
      await Assert.That(lease.RemainingTime).IsEqualTo(TimeSpan.FromSeconds(2));
      await Assert.That(lease.IsExpiringSoon(TimeSpan.FromSeconds(3))).IsTrue();

      clock.Advance(TimeSpan.FromSeconds(3));
      await Assert.That(lease.RemainingTime).IsEqualTo(TimeSpan.Zero);
      await Assert.That(lease.IsLost).IsTrue();
   }

   [Test]
   public async Task RunExclusiveAndDescriptorRunReleaseLeaseOnReturnAndException()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("run-node").UseStore(store).WithAutoRenew(false).Build();
      var res = LeaseResource.Global("scoped-work");

      var valueResult = await mgr.RunExclusiveAsync(res, (lease, _) => ValueTask.FromResult(lease.FencingToken.Value));
      await Assert.That(valueResult.IsSuccess).IsTrue();
      await Assert.That(valueResult.Success).IsEqualTo(1UL);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);

      var descriptor = new LeaseDescriptor(res, LeaseMode.Exclusive);
      var voidRan = false;
      var voidResult = await descriptor.RunAsync(mgr, (_, _) =>
      {
         voidRan = true;
         return ValueTask.CompletedTask;
      });

      await Assert.That(voidResult.IsSuccess).IsTrue();
      await Assert.That(voidRan).IsTrue();
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);

      await Assert.That(async () => await descriptor.RunAsync(mgr, (_, _) => throw new InvalidOperationException("boom")))
         .Throws<InvalidOperationException>();
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   public async Task FaultyObserverDoesNotDisruptOtherObserversOrLeaseOperations()
   {
      var faulty = new FaultyLeaseObserver();
      var recording = new RecordingLeaseObserver();

      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("obs-node")
         .WithAutoRenew(false)
         .AddObserver(faulty)
         .Build();

      using (mgr.Subscribe(recording))
      {
         await using var lease = (await mgr.AcquireGlobalAsync("obs-key")).Success!;
         await lease.RenewAsync();
      }

      var countBeforeUnsub = recording.Events.Count;
      await using var leaseAfter = (await mgr.AcquireGlobalAsync("obs-key")).Success!;

      await Assert.That(faulty.Invocations).IsGreaterThanOrEqualTo(4);
      await Assert.That(countBeforeUnsub).IsEqualTo(3);
      await Assert.That(recording.Events.Count).IsEqualTo(countBeforeUnsub);
   }

   [Test]
   public async Task NotificationBusReceivesPublishOnReleaseDowngradeForceRevokeAndOwnerRevoke()
   {
      var spyBus = new SpyNotificationBus();
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("bus-node")
         .UseNotificationBus(spyBus, ownsBus: true)
         .WithAutoRenew(false)
         .Build();

      var r1 = LeaseResource.Global("bus-1");
      var r2 = LeaseResource.Global("bus-2");
      var r3 = LeaseResource.Global("bus-3");

      await using (var l1 = (await mgr.AcquireAsync(r1)).Success!)
      {
         await l1.DowngradeToReadAsync();
      }

      _ = (await mgr.AcquireAsync(r2)).Success!;
      await mgr.ForceRevokeAsync(r2);

      _ = (await mgr.AcquireAsync(r3)).Success!;
      await mgr.RevokeByOwnerAsync("bus-node");

      await mgr.DisposeAsync();

      await Assert.That(spyBus.PublishedCount).IsGreaterThanOrEqualTo(4);
      await Assert.That(spyBus.DisposedCount).IsEqualTo(1);
   }

   [Test]
   public async Task DependencyInjectionRegistersAllCoreServicesWithStrictScopeValidation()
   {
      var services = new ServiceCollection();
      var observer = new RecordingLeaseObserver();

      services.AddBeskarLeases(b => b
         .WithOwnerId("di-node")
         .UseInMemoryStore(o => o.ShardCount = 8)
         .WithDefaultTtl(TimeSpan.FromSeconds(20))
         .WithDefaultAcquireTimeout(TimeSpan.FromSeconds(3))
         .WithPolling(TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(100))
         .WithAutoRenew(false)
         .AddObserver(observer));

      await using var provider = services.BuildServiceProvider(new ServiceProviderOptions
      {
         ValidateScopes = true,
         ValidateOnBuild = true
      });

      var manager = provider.GetRequiredService<ILeaseManager>();
      var store = provider.GetRequiredService<ILeaseStore>();
      var guard = provider.GetRequiredService<FencingGuard>();

      await using var lease = (await manager.AcquireEntityAsync("order", "42")).Success!;

      await Assert.That(manager.OwnerId).IsEqualTo("di-node");
      await Assert.That(manager.Store).IsSameReferenceAs(store);
      await Assert.That(guard.TryAccept(lease.Resource, lease.FencingToken)).IsTrue();
      await Assert.That(observer.CountKind(LeaseEventKind.Acquired)).IsEqualTo(1);
   }

   [Test]
   public async Task HandleDisposeIsIdempotentAndDisposedManagerRejectsNewAcquisitions()
   {
      await using var store = new InMemoryLeaseStore();
      var mgr = LeaseManager.CreateBuilder().WithOwnerId("dispose-node").UseStore(store, ownsStore: false).WithAutoRenew(false).Build();
      var res = LeaseResource.Global("idempotent-dispose");

      var lease = (await mgr.AcquireAsync(res)).Success!;
      await lease.DisposeAsync();
      await lease.DisposeAsync();
      var doubleRelease = await lease.ReleaseAsync();

      await mgr.DisposeAsync();
      await mgr.DisposeAsync();

      var postDisposeTry = await mgr.TryAcquireAsync(res);
      var postDisposeAcquire = await mgr.AcquireAsync(res);
      var postDisposeAll = await mgr.AcquireAllAsync([res]);

      await Assert.That(doubleRelease.IsSuccess).IsTrue();
      await Assert.That(postDisposeTry.Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That(postDisposeAcquire.Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That(postDisposeAll.Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That(store.ActiveHolderCount).IsEqualTo(0);
   }

   [Test]
   [Arguments("a", "b")]
   [Arguments("public", "orders")]
   [Arguments("billing", "invoices")]
   public async Task TableExtensionMethodsAcquireSharedReadsAndExclusiveWrites(string schema, string table)
   {
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId($"tbl-{schema}").WithAutoRenew(false).Build();

      await using (var r1 = (await mgr.AcquireTableReadAsync(schema, table)).Success!)
      await using (var r2 = (await mgr.AcquireTableReadAsync(schema, table)).Success!)
      {
         await Assert.That(r1.Mode).IsEqualTo(LeaseMode.Read);
         await Assert.That(r2.Mode).IsEqualTo(LeaseMode.Read);
      }

      await using var w = (await mgr.AcquireTableWriteAsync(schema, table)).Success!;
      await Assert.That(w.Mode).IsEqualTo(LeaseMode.Exclusive);
      await Assert.That(w.Resource.ToCanonicalKey()).IsEqualTo($"Table:{schema}:{table}");
   }

   [Test]
   public async Task ManagerHelperExtensionsCoverGlobalEntitySemaphoreAndPurge()
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 9, 1, 0, 0, 0, TimeSpan.Zero));
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("ext-node")
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(5))
         .WithAutoRenew(false)
         .Build();

      var g = (await mgr.AcquireGlobalAsync("g")).Success!;
      var e = (await mgr.AcquireEntityAsync("user", "u-1")).Success!;
      var s = (await mgr.AcquireSemaphoreAsync(LeaseResource.Global("sem-ext"), 2)).Success!;

      var active = (await mgr.ListActiveAsync()).Success!;
      var byOwner = (await mgr.ListByOwnerAsync("ext-node")).Success!;
      var inspected = (await mgr.InspectAsync(g.Resource)).Success!;

      await Assert.That(active.Count).IsEqualTo(3);
      await Assert.That(byOwner.Count).IsEqualTo(3);
      await Assert.That(inspected.Count).IsEqualTo(1);

      clock.Advance(TimeSpan.FromSeconds(10));
      var purged = (await mgr.PurgeExpiredAsync()).Success;
      await Assert.That(purged).IsEqualTo(3);

      await g.DisposeAsync();
      await e.DisposeAsync();
      await s.DisposeAsync();
      await Assert.That(g.LeaseId.StartsWith("ext-node:", StringComparison.Ordinal)).IsTrue();
      await Assert.That(int.Parse(g.LeaseId.Split(':')[1], CultureInfo.InvariantCulture)).IsGreaterThan(0);
   }
}
