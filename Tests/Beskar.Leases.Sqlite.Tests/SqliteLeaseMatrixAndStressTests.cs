using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using Beskar.Leases.Sqlite.Tests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Sqlite.Tests;

public sealed class SqliteLeaseMatrixAndStressTests
{
   [Test]
   [MatrixDataSource]
   public async Task ExpiryBoundaryMatrixRespectsExactUtcTicksAcrossAllModes(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode mode,
      [Matrix(1, 9, 10, 11, 120)] int advanceSeconds)
   {
      var clock = new FakeSqliteTimeProvider(new DateTimeOffset(2026, 4, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory(), clock);
      var res = LeaseResource.Global($"sq-exp-{mode.ToFastString()}-{advanceSeconds.ToString(CultureInfo.InvariantCulture)}");

      var g1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, mode, "o1", "l1", TimeSpan.FromSeconds(10), 1))).Success;
      clock.Advance(TimeSpan.FromSeconds(advanceSeconds));

      var renew = await store.RenewAsync(res, g1.LeaseId, g1.FencingToken, TimeSpan.FromSeconds(10));
      var expectedAlive = advanceSeconds < 10;

      await Assert.That(renew.IsSuccess).IsEqualTo(expectedAlive);

      if (!expectedAlive)
      {
         await Assert.That(renew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
         var g2 = (await store.TryAcquireAsync(new LeaseAcquireRequest(res, mode, "o2", "l2", TimeSpan.FromSeconds(10), 1))).Success;
         await Assert.That(g2.FencingToken).IsGreaterThan(g1.FencingToken);
      }
   }

   [Test]
   [MatrixDataSource]
   public async Task UpgradeAndDowngradeRejectMismatchedCredentialsAndExpiredHandles(
      [Matrix(false, true)] bool wrongLeaseId,
      [Matrix(false, true)] bool wrongToken,
      [Matrix(false, true)] bool expired)
   {
      if (!wrongLeaseId && !wrongToken && !expired)
      {
         return;
      }

      var clock = new FakeSqliteTimeProvider(new DateTimeOffset(2026, 5, 1, 0, 0, 0, TimeSpan.Zero));
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory(), clock);

      var readRes = LeaseResource.Table("public", "up_check");
      var exRes = LeaseResource.Table("public", "down_check");
      var readGrant = (await store.TryAcquireAsync(new LeaseAcquireRequest(readRes, LeaseMode.Read, "o", "lr", TimeSpan.FromSeconds(10)))).Success;
      var exGrant = (await store.TryAcquireAsync(new LeaseAcquireRequest(exRes, LeaseMode.Exclusive, "o", "le", TimeSpan.FromSeconds(10)))).Success;

      if (expired)
      {
         clock.Advance(TimeSpan.FromSeconds(15));
      }

      var upLeaseId = wrongLeaseId ? "wrong" : readGrant.LeaseId;
      var upToken = wrongToken ? readGrant.FencingToken.Next() : readGrant.FencingToken;
      var downLeaseId = wrongLeaseId ? "wrong" : exGrant.LeaseId;
      var downToken = wrongToken ? exGrant.FencingToken.Next() : exGrant.FencingToken;

      var up = await store.UpgradeAsync(readRes, upLeaseId, upToken, TimeSpan.FromSeconds(10));
      var down = await store.DowngradeAsync(exRes, downLeaseId, downToken, TimeSpan.FromSeconds(10));

      await Assert.That(up.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(down.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
   }

   [Test]
   [MatrixDataSource]
   public async Task SemaphoreConcurrencyLimitsEnforceExactBounds(
      [Matrix(1, 2, 3, 5, 8)] int limit,
      [Matrix(LeaseResourceKind.Global, LeaseResourceKind.Tenant, LeaseResourceKind.Partition)] LeaseResourceKind kind)
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var res = new LeaseResource(kind, "sem-scope", $"k-{limit.ToString(CultureInfo.InvariantCulture)}");
      var grants = new List<LeaseGrant>(limit);

      for (var i = 0; i < limit; i++)
      {
         var g = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o", $"l-{i.ToString(CultureInfo.InvariantCulture)}", TimeSpan.FromSeconds(30), limit));
         await Assert.That(g.IsSuccess).IsTrue();
         grants.Add(g.Success);
      }

      var overflow = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o", "overflow", TimeSpan.FromSeconds(30), limit));
      await Assert.That(overflow.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);

      await store.ReleaseAsync(res, grants[0].LeaseId, grants[0].FencingToken);
      var replacement = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Semaphore, "o", "rep", TimeSpan.FromSeconds(30), limit));
      await Assert.That(replacement.IsSuccess).IsTrue();
   }

   [Test]
   public async Task EnsureSchemaIsIdempotentAndParallelWalManagersNeverOverlap()
   {
      var tempDir = Path.Combine(Path.GetTempPath(), $"beskar-sqlite-stress-{Guid.NewGuid():N}");
      Directory.CreateDirectory(tempDir);
      var dbPath = Path.Combine(tempDir, "stress.db");

      try
      {
         await using (var bootstrap = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForFile(dbPath)))
         {
            await bootstrap.EnsureSchemaAsync();
            await bootstrap.EnsureSchemaAsync();
         }

         var res = LeaseResource.Global("wal-stress");
         var guard = new FencingGuard();
         var active = 0;
         var maxActive = 0;
         var violations = 0;
         var tasks = new Task[6];

         for (var w = 0; w < tasks.Length; w++)
         {
            var id = $"wal-{w.ToString(CultureInfo.InvariantCulture)}";
            tasks[w] = Task.Run(async () =>
            {
               await using var mgr = LeaseManager.CreateBuilder()
                  .WithOwnerId(id)
                  .UseSqliteFile(dbPath)
                  .WithPolling(TimeSpan.FromMilliseconds(5), TimeSpan.FromMilliseconds(25))
                  .WithAutoRenew(false)
                  .Build();

               for (var i = 0; i < 4; i++)
               {
                  await using var lease = (await mgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(15)))).Success!;
                  var now = Interlocked.Increment(ref active);

                  if (now > maxActive)
                  {
                     Interlocked.Exchange(ref maxActive, now);
                  }

                  if (!guard.TryAdvanceStrict(res, lease.FencingToken))
                  {
                     Interlocked.Increment(ref violations);
                  }

                  Interlocked.Decrement(ref active);
               }
            });
         }

         await Task.WhenAll(tasks);

         await Assert.That(maxActive).IsEqualTo(1);
         await Assert.That(violations).IsEqualTo(0);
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
}
