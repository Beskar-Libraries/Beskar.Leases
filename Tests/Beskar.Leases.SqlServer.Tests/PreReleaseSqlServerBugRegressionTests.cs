using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.SqlServer.Tests;

public sealed class PreReleaseSqlServerBugRegressionTests
{
   [Test]
   public async Task CanceledTokenPropagatesOperationCanceledExceptionInsteadOfStoreUnavailable()
   {
      await using var store = new SqlServerLeaseStore(new SqlServerLeaseStoreOptions
      {
         ConnectionString = "Server=127.0.0.1,1;Database=never;User Id=x;Password=y;Encrypt=False;Connect Timeout=1"
      });

      using var cts = new CancellationTokenSource();
      await cts.CancelAsync();

      await Assert.That(async () => await store.TryAcquireAsync(
         new LeaseAcquireRequest(LeaseResource.Global("cancel-sql"), LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)),
         cts.Token)).Throws<OperationCanceledException>();
   }

   [Test]
   public async Task AppLockStoreCanceledTokenPropagatesOperationCanceledExceptionInsteadOfStoreUnavailable()
   {
      await using var store = new SqlServerAppLockLeaseStore("Server=127.0.0.1,1;Database=never;User Id=x;Password=y;Encrypt=False;Connect Timeout=1");

      using var cts = new CancellationTokenSource();
      await cts.CancelAsync();

      await Assert.That(async () => await store.TryAcquireAsync(
         new LeaseAcquireRequest(LeaseResource.Global("cancel-applock"), LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)),
         cts.Token)).Throws<OperationCanceledException>();
   }
}
