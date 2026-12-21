using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.SqlServer.Tests;

public sealed class SqlServerSqlAndSecurityTests
{
   [Test]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("1dbo")]
   [Arguments("dbo-bad")]
   [Arguments("dbo; DROP TABLE x; --")]
   [Arguments("dbo'quote")]
   [Arguments("dbo\"quote")]
   [Arguments("dbo]inject")]
   [Arguments("dbo space")]
   [Arguments("dbo.dot")]
   [Arguments("dbo\0null")]
   [Arguments("unicode_äöü")]
   public async Task InvalidSchemaNameIsRejectedFailClosed(string badSchema)
   {
      await Assert.That(() => new SqlServerLeaseSql(badSchema, "BeskarLeases")).Throws<ArgumentException>();
   }

   [Test]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("9prefix")]
   [Arguments("bad-prefix")]
   [Arguments("pfx; EXEC xp_cmdshell 'x'; --")]
   [Arguments("pfx'quote")]
   [Arguments("pfx]bracket")]
   [Arguments("pfx space")]
   [Arguments("pfx.dot")]
   [Arguments("pfx\0null")]
   public async Task InvalidTablePrefixIsRejectedFailClosed(string badPrefix)
   {
      await Assert.That(() => new SqlServerLeaseSql("dbo", badPrefix)).Throws<ArgumentException>();
   }

   [Test]
   [MatrixDataSource]
   public async Task ValidSchemaAndPrefixGenerateFailClosedAtomicTSqlBatches(
      [Matrix("dbo", "leasing", "_sys")] string schema,
      [Matrix("BeskarLeases", "AppLocksV2")] string prefix)
   {
      var sql = new SqlServerLeaseSql(schema, prefix);

      await Assert.That(sql.FencesTable).IsEqualTo($"[{schema}].[{prefix}_Fences]");
      await Assert.That(sql.HoldersTable).IsEqualTo($"[{schema}].[{prefix}_Holders]");
      await Assert.That(sql.CreateSchemaSql).Contains($"CREATE TABLE {sql.FencesTable}");
      await Assert.That(sql.CreateSchemaSql).Contains($"CREATE TABLE {sql.HoldersTable}");
      await Assert.That(sql.TryAcquireBatchSql).Contains("IF @lockResult < 0");
      await Assert.That(sql.TryAcquireBatchSql).Contains("ROLLBACK TRAN");
      await Assert.That(sql.TryAcquireBatchSql).Contains("THROW 50001");
      await Assert.That(sql.UpgradeBatchSql).Contains("IF @lockResult < 0");
      await Assert.That(sql.DowngradeBatchSql).Contains("IF @lockResult < 0");
      await Assert.That(sql.RevokeByOwnerSql).Contains("OUTPUT DELETED.ResourceKind");
   }

   [Test]
   public async Task FormatAppLockResourceNameBoundsLongKeysTo255Characters()
   {
      var shortRes = LeaseResource.Entity("order", "42");
      var longRes = LeaseResource.Custom(new string('s', 200), new string('k', 200));

      var shortName = SqlServerAppLockLeaseStore.FormatAppLockResourceName(shortRes);
      var longName = SqlServerAppLockLeaseStore.FormatAppLockResourceName(longRes);

      await Assert.That(shortName).IsEqualTo("Entity:order:42");
      await Assert.That(longName.Length).IsLessThanOrEqualTo(255);
      await Assert.That(longName.StartsWith("bsklse:", StringComparison.Ordinal)).IsTrue();
   }

   [Test]
   public async Task ConstructorsAndValidationFailFastWithoutOpeningNetworkConnection()
   {
      await Assert.That(() => new SqlServerLeaseSql(new string('a', 65), "ok")).Throws<ArgumentException>();
      await Assert.That(() => new SqlServerLeaseSql("dbo", new string('a', 65))).Throws<ArgumentException>();
      await Assert.That(() => new SqlServerLeaseStore(new SqlServerLeaseStoreOptions())).Throws<ArgumentException>();
      await Assert.That(() => new SqlServerAppLockLeaseStore("   ")).Throws<ArgumentException>();

      var store = new SqlServerLeaseStore(new SqlServerLeaseStoreOptions
      {
         ConnectionString = "Server=127.0.0.1,1;Database=never;User Id=x;Password=y;Encrypt=False"
      });

      var appLock = new SqlServerAppLockLeaseStore("Server=127.0.0.1,1;Database=never;User Id=x;Password=y;Encrypt=False");

      var badRes = new LeaseResource((LeaseResourceKind)99, "s", "k");
      var validRes = LeaseResource.Global("ok");

      var badAcquire = await store.TryAcquireAsync(new LeaseAcquireRequest(badRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));
      var badTtl = await store.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Exclusive, "o", "l", TimeSpan.Zero));
      var badOwner = await store.ListByOwnerAsync("bad\0owner");
      var badRevoke = await store.RevokeByOwnerAsync("   ");

      var badAppSem = await appLock.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Semaphore, "o", "l", TimeSpan.FromSeconds(10), 2));
      var badAppRes = await appLock.TryAcquireAsync(new LeaseAcquireRequest(badRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));
      var unheldRelease = await appLock.ReleaseAsync(validRes, "missing", new FencingToken(1UL));
      var unheldRenew = await appLock.RenewAsync(validRes, "missing", new FencingToken(1UL), TimeSpan.FromSeconds(10));

      await store.DisposeAsync();
      await appLock.DisposeAsync();

      var disposedStore = await store.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));
      var disposedApp = await appLock.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));

      await Assert.That(badAcquire.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
      await Assert.That(badTtl.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(badOwner.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
      await Assert.That(badRevoke.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
      await Assert.That(badAppSem.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(badAppRes.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
      await Assert.That(unheldRelease.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(unheldRenew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(disposedStore.Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That(disposedApp.Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
   }

   [Test]
   public async Task BuilderExtensionsRejectInvalidConnectionStrings()
   {
      await Assert.That(() => LeaseManager.CreateBuilder().UseSqlServerStore("   ")).Throws<ArgumentException>();
      await Assert.That(() => LeaseManager.CreateBuilder().UseSqlServerAppLocks("   ")).Throws<ArgumentException>();
   }
}
