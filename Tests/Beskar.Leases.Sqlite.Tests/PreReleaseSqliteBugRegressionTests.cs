using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Sqlite.Tests;

public sealed class PreReleaseSqliteBugRegressionTests
{
   [Test]
   public async Task EnsureSchemaCreatesTablesEvenAfterEarlierOperationFailedWithAutoCreateDisabled()
   {
      var options = SqliteLeaseStoreOptions.ForInMemory();
      options.AutoCreateSchema = false;

      await using var store = new SqliteLeaseStore(options);
      var res = LeaseResource.Global("deferred-schema");

      var beforeSchema = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o1", "l1", TimeSpan.FromSeconds(10)));
      await Assert.That(beforeSchema.Failed).IsTrue();
      await Assert.That(beforeSchema.Error.Code).IsEqualTo(LeaseErrorCode.StoreUnavailable);

      await store.EnsureSchemaAsync();

      var afterSchema = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o1", "l1", TimeSpan.FromSeconds(10)));
      await Assert.That(afterSchema.IsSuccess).IsTrue();
   }
}
