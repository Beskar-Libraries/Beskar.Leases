using System.Globalization;
using Beskar.Audit.Contracts.Enums;
using Beskar.Audit.Contracts.Models;
using Beskar.Audit.DependencyInjection;
using Beskar.Audit.Integrity;
using Beskar.Audit.Sinks.DependencyInjection;
using Beskar.Audit.Sinks.Memory;
using Beskar.Leases.Audit;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.DependencyInjection;
using Beskar.Leases.Execution;
using Microsoft.Extensions.DependencyInjection;

Console.WriteLine("=== Beskar.Leases + Beskar.Audit Tamper-Evident SHA-256 Audit Trail Example ===");
Console.WriteLine();

var services = new ServiceCollection();

services.AddBeskarAudit(o => o.HashChainMode = AuditHashChainMode.InRecorder)
   .AddInMemorySink();

services.AddBeskarLeasesAudit(o =>
{
   o.ScopeId = "prod-eu-cluster";
   o.AuditRenewals = true;
   o.AuditContentions = true;
});

services.AddBeskarLeases(b => b
   .WithOwnerId("billing-node-01")
   .UseInMemoryStore()
   .WithDefaultTtl(TimeSpan.FromSeconds(15))
   .WithAutoRenew(false));

await using var provider = services.BuildServiceProvider(new ServiceProviderOptions
{
   ValidateScopes = true,
   ValidateOnBuild = true
});

var manager = provider.GetRequiredService<ILeaseManager>();
var auditObserver = provider.GetRequiredService<AuditLeaseObserver>();
var memoryAuditSink = provider.GetRequiredService<InMemoryAuditSink>();

Console.WriteLine("[1] Executing audited lease lifecycle, mode transitions, timeout, leader failover, and revocations...");

var orderLock = LeaseResource.Entity("order", "ord-9001");
await using (var lease = (await manager.AcquireAsync(orderLock)).Success!)
{
   _ = await manager.TryAcquireAsync(orderLock);
   _ = await manager.AcquireAsync(orderLock, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromMilliseconds(20)));
   _ = await lease.RenewAsync();
}

var ledgerTable = LeaseResource.Table("public", "ledger");
await using (var rwLease = (await manager.AcquireAsync(ledgerTable, LeaseMode.Read)).Success!)
{
   _ = await rwLease.UpgradeToWriteAsync();
   _ = await rwLease.DowngradeToReadAsync();
}

var stuckResource = LeaseResource.Global("stuck-migration");
var stuckLease = (await manager.AcquireAsync(stuckResource)).Success!;
_ = await manager.ForceRevokeAsync(stuckResource);
await stuckLease.DisposeAsync();

var workerResource = LeaseResource.Partition("payments", 3);
_ = await manager.AcquireAsync(workerResource);
_ = await manager.RevokeByOwnerAsync("billing-node-01");

await using (var election = manager.CreateLeaderElection(LeaseResource.Global("billing-scheduler")))
{
   using var electionCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
   await election.RunWhileLeaderAsync(async (_, _) =>
   {
      await electionCts.CancelAsync();
   }, electionCts.Token);
}

await auditObserver.FlushAsync();

Console.WriteLine();
Console.WriteLine("[2] Inspecting tamper-evident Beskar.Audit trail and verifying SHA-256 hash chain...");

var records = memoryAuditSink.Snapshot();

for (var i = 0; i < records.Count; i++)
{
   var r = records[i];
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    #{r.ScopeSequence.Value} [{r.Severity}] {r.EventCode} | actor={r.ActorId} | {r.Message}"));
}

var clusterChain = new List<AuditRecord>(records.Count);

for (var i = 0; i < records.Count; i++)
{
   if (records[i].ScopeType == "leases" && records[i].ScopeId == "prod-eu-cluster")
   {
      clusterChain.Add(records[i]);
   }
}

clusterChain.Sort(static (left, right) => left.ScopeSequence.Value.CompareTo(right.ScopeSequence.Value));

var verification = await AuditChainVerifier.VerifyAsync(ToAsyncEnumerable(clusterChain));
Console.WriteLine();
Console.WriteLine(string.Create(
   CultureInfo.InvariantCulture,
   $"    SHA-256 Hash Chain Valid: {verification.IsValid} ({verification.VerifiedCount} records verified, recorded={auditObserver.TotalRecorded}, dropped={auditObserver.TotalDropped}, failed={auditObserver.TotalFailed})"));

static async IAsyncEnumerable<AuditRecord> ToAsyncEnumerable(IReadOnlyList<AuditRecord> items)
{
   for (var i = 0; i < items.Count; i++)
   {
      yield return items[i];
   }

   await Task.CompletedTask;
}
