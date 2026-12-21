using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Sqlite.Tests.Support;
using Microsoft.Data.Sqlite;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Sqlite.Tests;

public sealed class SqliteHardeningAndDurabilityTests
{
   [Test]
   public async Task SemaphoreEnforcesMinimumConcurrencyAcrossAllActiveHolders()
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var res = LeaseResource.Global("sem-min-cap");

      var g1 = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o1", "l1", TimeSpan.FromMinutes(5), 5));
      var g2 = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o2", "l2", TimeSpan.FromMinutes(5), 2));
      var blocked = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o3", "l3", TimeSpan.FromMinutes(5), 5));

      await Assert.That(g1.IsSuccess).IsTrue();
      await Assert.That(g2.IsSuccess).IsTrue();
      await Assert.That(blocked.Failed).IsTrue();
      await Assert.That(blocked.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);

      await store.ReleaseAsync(res, g2.Success.LeaseId, g2.Success.FencingToken);

      var g3 = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o3", "l3", TimeSpan.FromMinutes(5), 5));
      await Assert.That(g3.IsSuccess).IsTrue();
   }

   [Test]
   [Arguments(LeaseMode.Read, 1)]
   [Arguments(LeaseMode.Semaphore, 3)]
   public async Task DuplicateActiveLeaseIdReturnsAlreadyHeldInsteadOfStoreUnavailable(LeaseMode mode, int maxConcurrency)
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var res = LeaseResource.Global($"dup-{mode.ToFastString()}");

      var first = await store.TryAcquireAsync(new LeaseAcquireRequest(res, mode, "o1", "same-lease-id", TimeSpan.FromMinutes(5), maxConcurrency));
      var duplicate = await store.TryAcquireAsync(new LeaseAcquireRequest(res, mode, "o2", "same-lease-id", TimeSpan.FromMinutes(5), maxConcurrency));

      await Assert.That(first.IsSuccess).IsTrue();
      await Assert.That(duplicate.Failed).IsTrue();
      await Assert.That(duplicate.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
   }

   [Test]
   public async Task ReleaseForceRevokeAndRevokeByOwnerIgnoreExpiredHolders()
   {
      var clock = new FakeSqliteTimeProvider(new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory(), clock);

      var r1 = LeaseResource.Global("exp-rel");
      var r2 = LeaseResource.Global("exp-force");
      var r3 = LeaseResource.Global("exp-owner");

      var g1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(r1, LeaseMode.Exclusive, "o1", "l1", TimeSpan.FromSeconds(10)))).Success;
      var g2 = (await store.TryAcquireAsync(new LeaseAcquireRequest(r2, LeaseMode.Exclusive, "o2", "l2", TimeSpan.FromSeconds(10)))).Success;
      _ = (await store.TryAcquireAsync(new LeaseAcquireRequest(r3, LeaseMode.Exclusive, "dead-owner", "l3", TimeSpan.FromSeconds(10)))).Success;

      clock.Advance(TimeSpan.FromSeconds(11));

      var releaseExpired = await store.ReleaseAsync(r1, g1.LeaseId, g1.FencingToken);
      var forceSingleExpired = await store.ForceRevokeAsync(r2, g2.LeaseId);
      var forceAllExpired = await store.ForceRevokeAsync(r2, null);
      var ownerRevokeExpired = await store.RevokeByOwnerAsync("dead-owner");
      var purged = await store.PurgeExpiredAsync();

      await Assert.That(releaseExpired.Failed).IsTrue();
      await Assert.That(releaseExpired.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(forceSingleExpired.Success).IsEqualTo(0);
      await Assert.That(forceAllExpired.Success).IsEqualTo(0);
      await Assert.That(ownerRevokeExpired.Success!.Count).IsEqualTo(0);
      await Assert.That(purged.Success).IsEqualTo(3);
   }

   [Test]
   [Arguments(true, "PRAGMA synchronous = FULL")]
   [Arguments(false, "PRAGMA synchronous = NORMAL")]
   public async Task WalFileHonorsFullSynchronousOptionAndSnapshotsOptionsAtConstruction(bool fullSync, string expectedSyncPragma)
   {
      var tempDir = Path.Combine(Path.GetTempPath(), $"beskar-sqlite-sync-{Guid.NewGuid():N}");
      Directory.CreateDirectory(tempDir);
      var dbPath = Path.Combine(tempDir, "sync.db");

      try
      {
         var options = SqliteLeaseStoreOptions.ForFile(dbPath);
         options.FullSynchronousWal = fullSync;

         await using var store = new SqliteLeaseStore(options);

         options.ConnectionString = "Data Source=mutated-invalid-path";
         options.TablePrefix = "bad;drop";
         options.FullSynchronousWal = !fullSync;

         await Assert.That(store.BuildPragmaSql()).Contains(expectedSyncPragma);

         var res = LeaseResource.Global("wal-sync");
         var grant = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o1", "l1", TimeSpan.FromMinutes(1)));
         await Assert.That(grant.IsSuccess).IsTrue();

         await using var verifyConn = new SqliteConnection(SqliteLeaseStoreOptions.ForFile(dbPath).ConnectionString);
         await verifyConn.OpenAsync();
         await using var modeCmd = verifyConn.CreateCommand();
         modeCmd.CommandText = "PRAGMA journal_mode;";
         var journalMode = Convert.ToString(await modeCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);

         await Assert.That(string.Equals(journalMode, "wal", StringComparison.OrdinalIgnoreCase)).IsTrue();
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
   public async Task ConcurrentDisposeDuringActiveOperationsDoesNotThrowObjectDisposedException()
   {
      var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      await store.EnsureSchemaAsync();

      var res = LeaseResource.Global("race-dispose");
      var tasks = new Task[12];

      for (var i = 0; i < tasks.Length; i++)
      {
         var idx = i;
         tasks[i] = Task.Run(async () =>
         {
            var r = await store.TryAcquireAsync(new LeaseAcquireRequest(
               res,
               LeaseMode.Read,
               $"o-{idx.ToString(CultureInfo.InvariantCulture)}",
               $"l-{idx.ToString(CultureInfo.InvariantCulture)}",
               TimeSpan.FromSeconds(10)));

            if (r.Failed)
            {
               await Assert.That(r.Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
            }
         });
      }

      await store.DisposeAsync();
      await Task.WhenAll(tasks);
   }
}
