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
      await Assert.That(sql.CreateSchemaSql).Contains("ResourceHash BINARY(32) NOT NULL");
      await Assert.That(sql.CreateSchemaSql).Contains("COLLATE Latin1_General_100_BIN2");
      await Assert.That(sql.CreateSchemaSql).Contains("PRIMARY KEY CLUSTERED (ResourceHash)");
      await Assert.That(sql.CreateSchemaSql).Contains("PRIMARY KEY CLUSTERED (ResourceHash, LeaseId)");
      await Assert.That(sql.CreateSchemaSql).Contains("sp_getapplock");
      await Assert.That(sql.CreateSchemaSql).Contains("THROW 50002");
      await Assert.That(sql.TryAcquireBatchSql).Contains("SYSUTCDATETIME()");
      await Assert.That(sql.TryAcquireBatchSql).Contains("@duplicateLease = 0");
      await Assert.That(sql.TryAcquireBatchSql).Contains("IF @lockResult < 0");
      await Assert.That(sql.TryAcquireBatchSql).Contains("ROLLBACK TRAN");
      await Assert.That(sql.TryAcquireBatchSql).Contains("THROW 50001");
      await Assert.That(sql.UpgradeBatchSql).Contains("IF @lockResult < 0");
      await Assert.That(sql.DowngradeBatchSql).Contains("IF @lockResult < 0");
      await Assert.That(sql.RenewSql).Contains("OUTPUT INSERTED.ExpiresAtTicks");
      await Assert.That(sql.ReleaseSql).Contains("ExpiresAtTicks > @nowTicks");
      await Assert.That(sql.ForceRevokeAllSql).Contains("ExpiresAtTicks > @nowTicks");
      await Assert.That(sql.ForceRevokeSingleSql).Contains("ExpiresAtTicks > @nowTicks");
      await Assert.That(sql.RevokeByOwnerSql).Contains("OUTPUT DELETED.ResourceKind");
      await Assert.That(sql.RevokeByOwnerSql).Contains("ExpiresAtTicks > @nowTicks");
   }

   [Test]
   public async Task FormatAppLockResourceNameProducesFixedCaseSensitiveSha256Identifier()
   {
      var lowerRes = LeaseResource.Entity("order", "42");
      var upperRes = LeaseResource.Entity("ORDER", "42");
      var longRes = LeaseResource.Custom(new string('s', 200), new string('k', 200));

      var lowerName = SqlServerAppLockLeaseStore.FormatAppLockResourceName(lowerRes);
      var upperName = SqlServerAppLockLeaseStore.FormatAppLockResourceName(upperRes);
      var longName = SqlServerAppLockLeaseStore.FormatAppLockResourceName(longRes);

      await Assert.That(lowerName.StartsWith("bsklse:", StringComparison.Ordinal)).IsTrue();
      await Assert.That(lowerName.Length).IsEqualTo(71);
      await Assert.That(lowerName).IsEqualTo(SqlServerAppLockLeaseStore.FormatAppLockResourceName(lowerRes));
      await Assert.That(lowerName).IsNotEqualTo(upperName);
      await Assert.That(longName.Length).IsEqualTo(71);
      await Assert.That(longName.Length).IsLessThanOrEqualTo(255);
   }

   [Test]
   public async Task AppLockStoreRejectsDowngradeFailClosedAndExposesSerializedFencingSequence()
   {
      await using var appLock = new SqlServerAppLockLeaseStore(new SqlServerLeaseStoreOptions
      {
         ConnectionString = "Server=127.0.0.1,1;Database=never;User Id=x;Password=y;Encrypt=False",
         SchemaName = "leasing",
         TablePrefix = "AppLocks"
      });

      var res = LeaseResource.Entity("order", "99");
      var downgrade = await appLock.DowngradeAsync(res, "l1", new FencingToken(1UL), TimeSpan.FromSeconds(10));

      await Assert.That(downgrade.Failed).IsTrue();
      await Assert.That(downgrade.Error.Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);
      await Assert.That(appLock.FenceSequence).IsEqualTo("[leasing].[AppLocks_AppLockFenceSeq]");
      await Assert.That(appLock.CreateSequenceSql).Contains("sp_getapplock");
      await Assert.That(appLock.CreateSequenceSql).Contains("CREATE SEQUENCE [leasing].[AppLocks_AppLockFenceSeq]");
   }

   [Test]
   public async Task TransactionLockNameIsBoundedCaseSensitiveAndDisjointFromAppLockNames()
   {
      await using var store = new SqlServerLeaseStore(new SqlServerLeaseStoreOptions
      {
         ConnectionString = "Server=127.0.0.1,1;Database=never;User Id=x;Password=y;Encrypt=False",
         SchemaName = new string('s', 48),
         TablePrefix = new string('t', 48)
      });

      var lower = LeaseResource.Custom(new string('a', 250), new string('b', 250));
      var upper = LeaseResource.Custom(new string('A', 250), new string('b', 250));

      var txLower = store.BuildTransactionLockName(lower);
      var txUpper = store.BuildTransactionLockName(upper);
      var appLower = SqlServerAppLockLeaseStore.FormatAppLockResourceName(lower);

      await Assert.That(txLower.Length).IsLessThanOrEqualTo(255);
      await Assert.That(txLower).IsNotEqualTo(txUpper);
      await Assert.That(txLower).IsNotEqualTo(appLower);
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
