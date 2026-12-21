using System.Diagnostics;
using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.PostgreSql.Tests;

public sealed class DockerPostgreSqlIntegrationTests
{
   private static string? GetConnectionString()
      => Environment.GetEnvironmentVariable("BESKAR_TEST_PG_CONN");

   private static string UniquePrefix(string tag)
      => $"pg_{tag}_{Guid.NewGuid():N}"[..24];

   [Test]
   [Arguments(false)]
   [Arguments(true)]
   public async Task DurableStoreSupportsExclusiveContentionRenewExpiryReleaseAndMonotonicFencing(bool unlogged)
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = UniquePrefix(unlogged ? "unlog" : "log");
      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = conn,
         TablePrefix = prefix,
         UseUnloggedTables = unlogged
      });

      var res = LeaseResource.Entity("order", $"ord-{Guid.NewGuid():N}");

      var g1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromSeconds(30), 1, "pg-meta"))).Success;
      var blocked = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "n2", "l2", TimeSpan.FromSeconds(30)));
      var renewed = await store.RenewAsync(res, g1.LeaseId, g1.FencingToken, TimeSpan.FromSeconds(45));
      var badRenew = await store.RenewAsync(res, "wrong", g1.FencingToken, TimeSpan.FromSeconds(30));
      var inspected = (await store.InspectAsync(res)).Success!;
      var released = await store.ReleaseAsync(res, g1.LeaseId, g1.FencingToken);
      var g2 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "n2", "l2", TimeSpan.FromSeconds(30)))).Success;

      await Assert.That(g1.FencingToken.Value).IsEqualTo(1UL);
      await Assert.That(blocked.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(renewed.IsSuccess).IsTrue();
      await Assert.That(badRenew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(inspected.Count).IsEqualTo(1);
      await Assert.That(inspected[0].Metadata).IsEqualTo("pg-meta");
      await Assert.That(released.IsSuccess).IsTrue();
      await Assert.That(g2.FencingToken).IsGreaterThan(g1.FencingToken);
   }

   [Test]
   public async Task DurableStoreSupportsReaderWriterUpgradeDowngradeSemaphoreAndRevocation()
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = UniquePrefix("rw");
      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = conn,
         TablePrefix = prefix
      });

      var rwRes = LeaseResource.Table("public", "ledger");
      var r1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(rwRes, LeaseMode.Read, "o1", "lr1", TimeSpan.FromSeconds(30)))).Success;
      var r2 = (await store.TryAcquireAsync(new LeaseAcquireRequest(rwRes, LeaseMode.Read, "o2", "lr2", TimeSpan.FromSeconds(30)))).Success;

      var blockedUpgrade = await store.UpgradeAsync(rwRes, r1.LeaseId, r1.FencingToken, TimeSpan.FromSeconds(30));
      await Assert.That(blockedUpgrade.Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);

      await store.ReleaseAsync(rwRes, r2.LeaseId, r2.FencingToken);
      var upgraded = (await store.UpgradeAsync(rwRes, r1.LeaseId, r1.FencingToken, TimeSpan.FromSeconds(30))).Success;
      var blockedRead = await store.TryAcquireAsync(new LeaseAcquireRequest(rwRes, LeaseMode.Read, "o3", "lr3", TimeSpan.FromSeconds(30)));
      var invalidUpgrade = await store.UpgradeAsync(rwRes, upgraded.LeaseId, upgraded.FencingToken, TimeSpan.FromSeconds(30));
      var downgraded = (await store.DowngradeAsync(rwRes, upgraded.LeaseId, upgraded.FencingToken, TimeSpan.FromSeconds(30))).Success;
      var invalidDowngrade = await store.DowngradeAsync(rwRes, downgraded.LeaseId, downgraded.FencingToken, TimeSpan.FromSeconds(30));
      var readerAfterDown = await store.TryAcquireAsync(new LeaseAcquireRequest(rwRes, LeaseMode.Read, "o3", "lr3", TimeSpan.FromSeconds(30)));

      await Assert.That(upgraded.Mode).IsEqualTo(LeaseMode.Exclusive);
      await Assert.That(upgraded.FencingToken).IsGreaterThan(r2.FencingToken);
      await Assert.That(blockedRead.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(invalidUpgrade.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);
      await Assert.That(downgraded.Mode).IsEqualTo(LeaseMode.Read);
      await Assert.That(downgraded.FencingToken).IsGreaterThan(upgraded.FencingToken);
      await Assert.That(invalidDowngrade.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);
      await Assert.That(readerAfterDown.IsSuccess).IsTrue();

      var semRes = LeaseResource.Global("pg-sem");
      _ = (await store.TryAcquireAsync(new LeaseAcquireRequest(semRes, LeaseMode.Semaphore, "dead-pod", "ls1", TimeSpan.FromSeconds(30), 2))).Success;
      _ = (await store.TryAcquireAsync(new LeaseAcquireRequest(semRes, LeaseMode.Semaphore, "dead-pod", "ls2", TimeSpan.FromSeconds(30), 2))).Success;
      var semFull = await store.TryAcquireAsync(new LeaseAcquireRequest(semRes, LeaseMode.Semaphore, "other", "ls3", TimeSpan.FromSeconds(30), 2));
      var byOwner = (await store.ListByOwnerAsync("dead-pod")).Success!;
      var ownerRevoked = (await store.RevokeByOwnerAsync("dead-pod")).Success!;
      var forceRevoked = (await store.ForceRevokeAsync(rwRes)).Success;

      await Assert.That(semFull.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(byOwner.Count).IsEqualTo(2);
      await Assert.That(ownerRevoked.Count).IsEqualTo(1);
      await Assert.That(forceRevoked).IsEqualTo(2);
   }

   [Test]
   public async Task DurableStoreHandlesHighContentionParallelWorkersWithZeroOverlap()
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = UniquePrefix("conc");
      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = conn,
         TablePrefix = prefix,
         UseUnloggedTables = true
      });
      await store.EnsureSchemaAsync();

      var res = LeaseResource.Global("pg-stress");
      var guard = new FencingGuard();
      var inCritical = 0;
      var maxActive = 0;
      var violations = 0;
      var tasks = new Task[10];

      for (var w = 0; w < tasks.Length; w++)
      {
         var id = $"pg-w-{w.ToString(CultureInfo.InvariantCulture)}";
         tasks[w] = Task.Run(async () =>
         {
            await using var mgr = LeaseManager.CreateBuilder()
               .WithOwnerId(id)
               .UseStore(store, ownsStore: false)
               .WithPolling(TimeSpan.FromMilliseconds(5), TimeSpan.FromMilliseconds(20))
               .WithAutoRenew(false)
               .Build();

            for (var i = 0; i < 4; i++)
            {
               await using var lease = (await mgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(15)))).Success!;
               var active = Interlocked.Increment(ref inCritical);

               if (active > maxActive)
               {
                  Interlocked.Exchange(ref maxActive, active);
               }

               if (!guard.TryAdvanceStrict(res, lease.FencingToken))
               {
                  Interlocked.Increment(ref violations);
               }

               Interlocked.Decrement(ref inCritical);
            }
         });
      }

      await Task.WhenAll(tasks);

      await Assert.That(maxActive).IsEqualTo(1);
      await Assert.That(violations).IsEqualTo(0);
   }

   [Test]
   public async Task AdvisoryLocksEnforceSessionExclusionSharedReadsAndMismatchedReleaseGuard()
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      await using var storeA = new PostgresAdvisoryLeaseStore(new PostgreSqlLeaseStoreOptions { ConnectionString = conn });
      await using var storeB = new PostgresAdvisoryLeaseStore(new PostgreSqlLeaseStoreOptions { ConnectionString = conn });

      var exRes = LeaseResource.Global($"adv-ex-{Guid.NewGuid():N}");
      var g1 = (await storeA.TryAcquireAsync(new LeaseAcquireRequest(exRes, LeaseMode.Exclusive, "a", "la", TimeSpan.FromSeconds(30)))).Success;
      var blockedB = await storeB.TryAcquireAsync(new LeaseAcquireRequest(exRes, LeaseMode.Exclusive, "b", "lb", TimeSpan.FromSeconds(30)));
      var wrongTokenRel = await storeA.ReleaseAsync(exRes, g1.LeaseId, g1.FencingToken.Next());
      var validRel = await storeA.ReleaseAsync(exRes, g1.LeaseId, g1.FencingToken);
      var g2 = (await storeB.TryAcquireAsync(new LeaseAcquireRequest(exRes, LeaseMode.Exclusive, "b", "lb", TimeSpan.FromSeconds(30)))).Success;
      await storeB.ReleaseAsync(exRes, g2.LeaseId, g2.FencingToken);

      var rwRes = LeaseResource.Table("public", $"adv_rw_{Guid.NewGuid():N}"[..20]);
      var r1 = (await storeA.TryAcquireAsync(new LeaseAcquireRequest(rwRes, LeaseMode.Read, "a", "ra", TimeSpan.FromSeconds(30)))).Success;
      var r2 = (await storeB.TryAcquireAsync(new LeaseAcquireRequest(rwRes, LeaseMode.Read, "b", "rb", TimeSpan.FromSeconds(30)))).Success;
      await storeA.ReleaseAsync(rwRes, r1.LeaseId, r1.FencingToken);
      await storeB.ReleaseAsync(rwRes, r2.LeaseId, r2.FencingToken);

      await Assert.That(blockedB.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(wrongTokenRel.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(validRel.IsSuccess).IsTrue();
      await Assert.That(g2.FencingToken).IsGreaterThan(g1.FencingToken);
   }

   [Test]
   public async Task ListenNotifyBusWakesWaitingPodInstantlyAndCleansUpCancelledWaiters()
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = UniquePrefix("ln");
      var channel = $"ch_{Guid.NewGuid():N}"[..20];

      await using var busA = new PostgresListenNotifyBus(conn, channel);
      await using var busB = new PostgresListenNotifyBus(conn, channel);
      await busA.StartAsync();
      await busB.StartAsync();

      await using var mgrA = LeaseManager.CreateBuilder()
         .WithOwnerId("pg-a")
         .UsePostgreSqlStore(conn, o => o.TablePrefix = prefix)
         .UseNotificationBus(busA)
         .WithPolling(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5))
         .WithAutoRenew(false)
         .Build();

      await using var mgrB = LeaseManager.CreateBuilder()
         .WithOwnerId("pg-b")
         .UsePostgreSqlStore(conn, o => o.TablePrefix = prefix)
         .UseNotificationBus(busB)
         .WithPolling(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5))
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Global("pg-notify-handoff");
      var leaseA = (await mgrA.AcquireAsync(res)).Success!;

      var waitB = mgrB.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5))).AsTask();
      await Task.Delay(50);

      var sw = Stopwatch.StartNew();
      await leaseA.DisposeAsync();
      await using var leaseB = (await waitB).Success!;
      sw.Stop();

      await Assert.That(leaseB.FencingToken).IsGreaterThan(leaseA.FencingToken);
      await Assert.That(sw.ElapsedMilliseconds).IsLessThan(2_000L);

      var cancelRes = LeaseResource.Global("pg-notify-cancel");
      using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));

      try
      {
         await busB.WaitForReleaseAsync(cancelRes, TimeSpan.FromSeconds(5), cts.Token);
      }
      catch (OperationCanceledException)
      {
      }

      await Assert.That(busB.PendingWaiterCount).IsEqualTo(0);
   }
}
