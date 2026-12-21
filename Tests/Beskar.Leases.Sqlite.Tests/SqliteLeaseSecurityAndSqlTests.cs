using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Sqlite.Tests;

public sealed class SqliteLeaseSecurityAndSqlTests
{
   [Test]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("1starts_with_digit")]
   [Arguments("bad-hyphen")]
   [Arguments("bad; DROP TABLE x; --")]
   [Arguments("bad'quote")]
   [Arguments("bad\"double")]
   [Arguments("bad space")]
   [Arguments("bad.dot")]
   [Arguments("bad/slash")]
   [Arguments("bad\0null")]
   [Arguments("unicode_äöü")]
   public async Task InvalidTablePrefixIsRejectedFailClosedAgainstSqlInjection(string badPrefix)
   {
      var options = SqliteLeaseStoreOptions.ForInMemory(badPrefix);
      await Assert.That(() => new SqliteLeaseStore(options)).Throws<ArgumentException>();
   }

   [Test]
   [Arguments("leases")]
   [Arguments("_private_leases")]
   [Arguments("Beskar_Leases_V2")]
   [Arguments("app123")]
   public async Task ValidTablePrefixesCompileAndOperateCleanly(string validPrefix)
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory(validPrefix));
      var res = LeaseResource.Global("prefix-ok");
      var grant = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "owner", "l1", TimeSpan.FromSeconds(10)));

      await Assert.That(grant.IsSuccess).IsTrue();
   }

   [Test]
   [Arguments("'; DROP TABLE beskar_leases; --")]
   [Arguments("1 OR 1=1; DELETE FROM beskar_leases_fencing;")]
   [Arguments("\" UNION SELECT * FROM sqlite_master --")]
   [Arguments("a'b\"c;d--e/*f*/")]
   public async Task SqlInjectionPayloadsInResourceOwnerAndMetadataAreSafelyParameterized(string hostileInput)
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var res = LeaseResource.Custom(hostileInput, hostileInput);
      var sentinel = LeaseResource.Global("sentinel");

      var sentinelGrant = await store.TryAcquireAsync(new LeaseAcquireRequest(sentinel, LeaseMode.Exclusive, "safe", "ls", TimeSpan.FromSeconds(30)));
      var hostileGrant = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, hostileInput, "lh", TimeSpan.FromSeconds(30), 1, hostileInput));
      var inspected = await store.InspectAsync(res);
      var byOwner = await store.ListByOwnerAsync(hostileInput);
      var sentinelStillThere = await store.InspectAsync(sentinel);

      await Assert.That(sentinelGrant.IsSuccess).IsTrue();
      await Assert.That(hostileGrant.IsSuccess).IsTrue();
      await Assert.That(inspected.Success!.Count).IsEqualTo(1);
      await Assert.That(inspected.Success[0].Metadata).IsEqualTo(hostileInput);
      await Assert.That(byOwner.Success!.Count).IsEqualTo(1);
      await Assert.That(sentinelStillThere.Success!.Count).IsEqualTo(1);
   }

   [Test]
   public async Task OverlengthTablePrefixAndInvalidConnectionStringAreRejected()
   {
      var tooLong = SqliteLeaseStoreOptions.ForInMemory(new string('a', 65));
      var emptyConn = new SqliteLeaseStoreOptions { ConnectionString = "   " };

      await Assert.That(() => new SqliteLeaseStore(tooLong)).Throws<ArgumentException>();
      await Assert.That(() => new SqliteLeaseStore(emptyConn)).Throws<ArgumentException>();
   }

   [Test]
   public async Task ValidationRejectsBadParametersBeforeDatabaseWork()
   {
      await using var store = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());
      var badRes = new LeaseResource((LeaseResourceKind)99, "s", "k");
      var validRes = LeaseResource.Global("ok");

      var badAcquire = await store.TryAcquireAsync(new LeaseAcquireRequest(badRes, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)));
      var badTtl = await store.TryAcquireAsync(new LeaseAcquireRequest(validRes, LeaseMode.Exclusive, "o", "l", TimeSpan.Zero));
      var badOwnerList = await store.ListByOwnerAsync("bad\0owner");
      var badOwnerRevoke = await store.RevokeByOwnerAsync("   ");

      await Assert.That(badAcquire.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
      await Assert.That(badTtl.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(badOwnerList.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
      await Assert.That(badOwnerRevoke.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
   }
}
