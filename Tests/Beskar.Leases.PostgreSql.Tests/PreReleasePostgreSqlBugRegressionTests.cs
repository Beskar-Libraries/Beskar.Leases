using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.PostgreSql.Tests;

public sealed class PreReleasePostgreSqlBugRegressionTests
{
   [Test]
   public async Task TryAcquireAtomicSqlHandlesExpiredSameLeaseIdWithoutPkViolationOrSiblingCteConflict()
   {
      var sql = new PostgreSqlLeaseSql("public", "beskar_leases");

      await Assert.That(sql.TryAcquireAtomicSql).Contains("ON CONFLICT (resource_kind, resource_scope, resource_key, lease_id) DO UPDATE");
      await Assert.That(sql.TryAcquireAtomicSql).Contains("h.lease_id <> @leaseId");
   }

   [Test]
   public async Task LiveExpiredLeaseIdCanBeReacquiredWithoutPrimaryKeyViolation()
   {
      var conn = Environment.GetEnvironmentVariable("BESKAR_TEST_PG_CONN");
      Skip.When(string.IsNullOrWhiteSpace(conn), "Set BESKAR_TEST_PG_CONN to run live PostgreSQL integration tests.");

      var prefix = $"pg_reacq_{Guid.NewGuid():N}"[..24];
      var clock = new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero);
      var timeProvider = new FixedPgTimeProvider(clock);

      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = conn,
         TablePrefix = prefix,
         UseClientClock = true
      }, timeProvider);

      var res = LeaseResource.Global("reacq-same-id");
      var first = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o1", "reused-id", TimeSpan.FromSeconds(5)));
      await Assert.That(first.IsSuccess).IsTrue();

      timeProvider.Advance(TimeSpan.FromSeconds(10));

      var second = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o2", "reused-id", TimeSpan.FromSeconds(10)));
      await Assert.That(second.IsSuccess).IsTrue();
      await Assert.That(second.Success.FencingToken).IsGreaterThan(first.Success.FencingToken);
   }

   [Test]
   public async Task CanceledTokenPropagatesOperationCanceledExceptionInsteadOfStoreUnavailable()
   {
      await using var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = "Host=127.0.0.1;Port=1;Database=never_connect;Username=x;Password=y"
      });

      using var cts = new CancellationTokenSource();
      await cts.CancelAsync();

      await Assert.That(async () => await store.TryAcquireAsync(
         new LeaseAcquireRequest(LeaseResource.Global("cancel-pg"), LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)),
         cts.Token)).Throws<OperationCanceledException>();
   }
}
