using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Execution;
using Beskar.Leases.Generator.Tests.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Generator.Tests;

public sealed class LeasesGeneratorRuntimeTests
{
   [Test]
   public async Task GeneratedCatalogExposesExpectedDescriptorsAndRegisteredNames()
   {
      var guid = Guid.Parse("11111111-2222-3333-4444-555555555555");

      await Assert.That(FullFeatureLeases.RegisteredLeases.Count).IsEqualTo(7);
      await Assert.That(FullFeatureLeases.NightlySync.Resource.ToCanonicalKey()).IsEqualTo("Global:global:gen.NightlySync");
      await Assert.That(FullFeatureLeases.NightlySync.DefaultTtl).IsEqualTo(TimeSpan.FromSeconds(45));
      await Assert.That(FullFeatureLeases.NightlySync.DefaultAcquireTimeout).IsEqualTo(TimeSpan.FromSeconds(3));
      await Assert.That(FullFeatureLeases.Order("abc").Resource.ToCanonicalKey()).IsEqualTo("Entity:gen.Order:abc");
      await Assert.That(FullFeatureLeases.Order(guid).Resource.ToCanonicalKey()).IsEqualTo("Entity:gen.Order:11111111222233334444555555555555");
      await Assert.That(FullFeatureLeases.Order(999L).Resource.ToCanonicalKey()).IsEqualTo("Entity:gen.Order:999");
      await Assert.That(FullFeatureLeases.Order(7).Resource.ToCanonicalKey()).IsEqualTo("Entity:gen.Order:7");
      await Assert.That(FullFeatureLeases.OrdersTable.Resource.ToCanonicalKey()).IsEqualTo("Table:sales:orders");
      await Assert.That(FullFeatureLeases.OrdersTableRow("row-5").Resource.ToCanonicalKey()).IsEqualTo("TableRow:sales.orders:row-5");
      await Assert.That(FullFeatureLeases.ApiWorkers.DefaultMode).IsEqualTo(LeaseMode.Semaphore);
      await Assert.That(FullFeatureLeases.ApiWorkers.MaxConcurrency).IsEqualTo(3);
      await Assert.That(FullFeatureLeases.Quota("acme").Resource.ToCanonicalKey()).IsEqualTo("Tenant:acme:gen.Quota");
      await Assert.That(FullFeatureLeases.Events(4).Resource.ToCanonicalKey()).IsEqualTo("Partition:gen.order-events:4");
      await Assert.That(FullFeatureLeases.SchedulerLease.Resource.ToCanonicalKey()).IsEqualTo("Global:global:gen.leader.Scheduler");
   }

   [Test]
   public async Task GeneratedDescriptorsAcquireAndReleaseAgainstLiveLeaseManager()
   {
      await using var manager = LeaseManager.CreateBuilder().WithOwnerId("gen-rt").WithAutoRenew(false).Build();

      await using (var global = (await FullFeatureLeases.NightlySync.AcquireAsync(manager)).Success!)
      {
         await Assert.That(global.Mode).IsEqualTo(LeaseMode.Exclusive);
      }

      await using (var keyed = (await FullFeatureLeases.Order(42).AcquireAsync(manager)).Success!)
      {
         await Assert.That(keyed.Resource.Key).IsEqualTo("42");
      }

      await using (var tableRead = (await FullFeatureLeases.OrdersTable.AcquireReadAsync(manager)).Success!)
      {
         await Assert.That(tableRead.Mode).IsEqualTo(LeaseMode.Read);
      }

      await using (var row = (await FullFeatureLeases.OrdersTableRow("r-1").AcquireAsync(manager)).Success!)
      {
         await Assert.That(row.Resource.Kind).IsEqualTo(LeaseResourceKind.TableRow);
      }

      await using var p1 = (await FullFeatureLeases.ApiWorkers.AcquirePermitAsync(manager)).Success!;
      await using var p2 = (await FullFeatureLeases.ApiWorkers.AcquirePermitAsync(manager)).Success!;
      await using var p3 = (await FullFeatureLeases.ApiWorkers.AcquirePermitAsync(manager)).Success!;
      var p4 = await FullFeatureLeases.ApiWorkers.TryAcquireAsync(manager);
      await Assert.That(p4.Failed).IsTrue();
      await Assert.That(p4.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);

      await using var election = FullFeatureLeases.CreateSchedulerElection(manager, metadata: "test");
      using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
      var elected = false;
      await election.RunWhileLeaderAsync(async (_, _) =>
      {
         elected = true;
         await cts.CancelAsync();
      }, cts.Token);

      await Assert.That(elected).IsTrue();
   }

   [Test]
   public async Task NestedCatalogGeneratesValidStaticMembersInsideEnclosingType()
   {
      await Assert.That(NestedCatalogHost.InnerLeases.RegisteredLeases.Count).IsEqualTo(2);
      await Assert.That(NestedCatalogHost.InnerLeases.SyncJob.Resource.ToCanonicalKey()).IsEqualTo("Global:global:nested.SyncJob");
      await Assert.That(NestedCatalogHost.InnerLeases.Document("doc-9").Resource.ToCanonicalKey()).IsEqualTo("Entity:nested.Document:doc-9");
      await Assert.That(NestedCatalogHost.InnerLeases.Document("doc-9").DefaultTtl).IsNull();
   }
}
