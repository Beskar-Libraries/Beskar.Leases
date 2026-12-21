using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.PostgreSql.Tests;

public sealed class DockerPostgreSqlMatrixTests
{
   private static string? GetConnectionString()
      => Environment.GetEnvironmentVariable("BESKAR_TEST_PG_CONN");

   private static string UniquePrefix(string tag)
      => $"pgm_{tag}_{Guid.NewGuid():N}"[..24];

   [Test]
   [MatrixDataSource]
   public async Task LivePostgreSqlCrossModeMatrixEnforcesExactLockingSemantics(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode firstMode,
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode secondMode,
      [Matrix(1, 2)] int semaphoreLimit)
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = UniquePrefix("mx");
      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = conn,
         TablePrefix = prefix,
         UseUnloggedTables = true
      });

      var res = LeaseResource.Global($"pg-{firstMode.ToFastString()}-{secondMode.ToFastString()}-{semaphoreLimit.ToString(CultureInfo.InvariantCulture)}");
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
   [Arguments("'; DROP TABLE pgm_inj; --")]
   [Arguments("1 OR 1=1; DELETE FROM pg_class;")]
   [Arguments("a'b\"c;d--e/*f*/")]
   public async Task LivePostgreSqlParameterizesHostileSqlInjectionPayloadsSafely(string hostile)
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = UniquePrefix("inj");
      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = conn,
         TablePrefix = prefix
      });

      var res = LeaseResource.Custom(hostile, hostile);
      var grant = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, hostile, "lh", TimeSpan.FromSeconds(30), 1, hostile));
      var inspected = await store.InspectAsync(res);
      var byOwner = await store.ListByOwnerAsync(hostile);

      await Assert.That(grant.IsSuccess).IsTrue();
      await Assert.That(inspected.Success!.Count).IsEqualTo(1);
      await Assert.That(inspected.Success[0].Metadata).IsEqualTo(hostile);
      await Assert.That(byOwner.Success!.Count).IsEqualTo(1);
   }

   [Test]
   [MatrixDataSource]
   public async Task LivePostgreSqlListActiveFiltersByKindAndScopePrefix(
      [Matrix(null, LeaseResourceKind.Global, LeaseResourceKind.Entity, LeaseResourceKind.Table)] LeaseResourceKind? kindFilter,
      [Matrix(null, "ord", "pub", "missing")] string? scopePrefix)
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = UniquePrefix("ls");
      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = conn,
         TablePrefix = prefix,
         UseUnloggedTables = true
      });

      await store.TryAcquireAsync(new LeaseAcquireRequest(LeaseResource.Global("g1"), LeaseMode.Exclusive, "o", "l1", TimeSpan.FromSeconds(30)));
      await store.TryAcquireAsync(new LeaseAcquireRequest(LeaseResource.Entity("orders", "1"), LeaseMode.Exclusive, "o", "l2", TimeSpan.FromSeconds(30)));
      await store.TryAcquireAsync(new LeaseAcquireRequest(LeaseResource.Table("public", "ledger"), LeaseMode.Exclusive, "o", "l3", TimeSpan.FromSeconds(30)));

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
   }

   [Test]
   public async Task LivePostgreSqlMaxValueTtlSaturatesAndPurgeExpiredRemovesExpiredRows()
   {
      var conn = GetConnectionString();

      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = UniquePrefix("sat");
      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = conn,
         TablePrefix = prefix
      });

      var maxRes = LeaseResource.Global("pg-max-ttl");
      var shortRes = LeaseResource.Global("pg-short-ttl");

      var maxGrant = (await store.TryAcquireAsync(new LeaseAcquireRequest(maxRes, LeaseMode.Exclusive, "o1", "l1", TimeSpan.MaxValue))).Success;
      _ = (await store.TryAcquireAsync(new LeaseAcquireRequest(shortRes, LeaseMode.Exclusive, "o2", "l2", TimeSpan.FromMilliseconds(40)))).Success;

      await Task.Delay(75);
      var purged = (await store.PurgeExpiredAsync()).Success;

      await Assert.That(maxGrant.ExpiresAtUtc).IsEqualTo(DateTimeOffset.MaxValue);
      await Assert.That(purged).IsEqualTo(1);
   }
}
