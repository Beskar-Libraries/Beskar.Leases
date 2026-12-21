using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.PostgreSql.Tests;

public sealed class PostgreSqlSqlAndSecurityTests
{
   [Test]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("1schema")]
   [Arguments("bad-name")]
   [Arguments("pub; DROP TABLE x; --")]
   [Arguments("pub'quote")]
   [Arguments("pub\"double")]
   [Arguments("pub space")]
   [Arguments("pub.dot")]
   [Arguments("pub/slash")]
   [Arguments("pub\0null")]
   [Arguments("unicode_äöü")]
   public async Task InvalidSchemaNameIsRejectedFailClosed(string badSchema)
   {
      await Assert.That(() => new PostgreSqlLeaseSql(badSchema, "beskar_leases")).Throws<ArgumentException>();
   }

   [Test]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("9prefix")]
   [Arguments("bad-prefix")]
   [Arguments("pfx; DELETE FROM users; --")]
   [Arguments("pfx'quote")]
   [Arguments("pfx\"quote")]
   [Arguments("pfx space")]
   [Arguments("pfx.dot")]
   [Arguments("pfx\0null")]
   public async Task InvalidTablePrefixIsRejectedFailClosed(string badPrefix)
   {
      await Assert.That(() => new PostgreSqlLeaseSql("public", badPrefix)).Throws<ArgumentException>();
   }

   [Test]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("1chan")]
   [Arguments("chan; NOTIFY evil; --")]
   [Arguments("chan'quote")]
   [Arguments("chan-hyphen")]
   [Arguments("chan space")]
   [Arguments("chan.dot")]
   public async Task ListenNotifyBusRejectsInvalidChannelNames(string badChannel)
   {
      await Assert.That(() => new PostgresListenNotifyBus("Host=localhost;Database=test", badChannel)).Throws<ArgumentException>();
   }

   [Test]
   [MatrixDataSource]
   public async Task ValidSchemaPrefixAndUnloggedFlagsGenerateExpectedAtomicSql(
      [Matrix("public", "leasing", "_internal")] string schema,
      [Matrix("beskar_leases", "app_locks_v2")] string prefix,
      [Matrix(false, true)] bool unlogged)
   {
      var sql = new PostgreSqlLeaseSql(schema, prefix, unlogged);

      await Assert.That(sql.FencesTable).IsEqualTo($"\"{schema}\".\"{prefix}_fences\"");
      await Assert.That(sql.HoldersTable).IsEqualTo($"\"{schema}\".\"{prefix}_holders\"");
      await Assert.That(sql.CreateSchemaSql.Contains("CREATE UNLOGGED TABLE", StringComparison.Ordinal)).IsEqualTo(unlogged);
      await Assert.That(sql.AdvisoryXactLockSql).Contains("pg_advisory_xact_lock");
      await Assert.That(sql.TryAcquireAtomicSql).Contains("WITH pruned AS");
      await Assert.That(sql.UpgradeAtomicSql).Contains("mode = 1");
      await Assert.That(sql.DowngradeAtomicSql).Contains("mode = 2");
      await Assert.That(sql.RevokeByOwnerSql).Contains("RETURNING resource_kind");
      await Assert.That(sql.ListByOwnerSql).Contains("owner_id = @ownerId");
   }

   [Test]
   public async Task StoreConstructorsRejectMissingConnectionStringAndOverlengthIdentifiers()
   {
      await Assert.That(() => new PostgreSqlLeaseSql(new string('a', 64), "ok")).Throws<ArgumentException>();
      await Assert.That(() => new PostgreSqlLeaseSql("public", new string('a', 64))).Throws<ArgumentException>();
      await Assert.That(() => new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions())).Throws<ArgumentException>();
      await Assert.That(() => new PostgresAdvisoryLeaseStore(new PostgreSqlLeaseStoreOptions())).Throws<ArgumentException>();
      await Assert.That(() => new PostgresListenNotifyBus("   ")).Throws<ArgumentException>();
   }

   [Test]
   public async Task StoresFailFastOnValidationAndDisposalWithoutOpeningNetworkConnection()
   {
      var store = new PostgreSqlLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = "Host=127.0.0.1;Port=1;Database=never_connect;Username=x;Password=y"
      });

      var advisory = new PostgresAdvisoryLeaseStore(new PostgreSqlLeaseStoreOptions
      {
         ConnectionString = "Host=127.0.0.1;Port=1;Database=never_connect;Username=x;Password=y"
      });

      var badRes = new LeaseResource((LeaseResourceKind)99, "s", "k");
      var validRes = LeaseResource.Global("ok");

      var badStoreAcquire = await store.TryAcquireAsync(new LeaseAcquireRequest(badRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));
      var badStoreTtl = await store.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Exclusive, "o", "l", TimeSpan.Zero));
      var badStoreOwner = await store.ListByOwnerAsync("bad\0owner");
      var badStoreRevoke = await store.RevokeByOwnerAsync("   ");

      var badAdvisorySem = await advisory.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Semaphore, "o", "l", TimeSpan.FromSeconds(10), 2));
      var badAdvisoryRes = await advisory.TryAcquireAsync(new LeaseAcquireRequest(badRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));
      var advisoryUnheldRelease = await advisory.ReleaseAsync(validRes, "unknown-lease", new FencingToken(1UL));
      var advisoryUnheldRenew = await advisory.RenewAsync(validRes, "unknown-lease", new FencingToken(1UL), TimeSpan.FromSeconds(10));

      await store.DisposeAsync();
      await advisory.DisposeAsync();

      var disposedStore = await store.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));
      var disposedAdvisory = await advisory.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));

      await Assert.That(badStoreAcquire.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
      await Assert.That(badStoreTtl.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(badStoreOwner.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
      await Assert.That(badStoreRevoke.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
      await Assert.That(badAdvisorySem.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(badAdvisoryRes.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
      await Assert.That(advisoryUnheldRelease.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(advisoryUnheldRenew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(disposedStore.Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That(disposedAdvisory.Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
   }

   [Test]
   public async Task BuilderExtensionsRejectInvalidArguments()
   {
      await Assert.That(() => LeaseManager.CreateBuilder().UsePostgreSqlStore("   ")).Throws<ArgumentException>();
      await Assert.That(() => LeaseManager.CreateBuilder().UsePostgreSqlAdvisoryLocks("   ")).Throws<ArgumentException>();
      await Assert.That(() => LeaseManager.CreateBuilder().UsePostgreSqlListenNotify("   ")).Throws<ArgumentException>();
   }
}
