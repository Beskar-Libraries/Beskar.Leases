using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Example.Core;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using Beskar.Leases.Storage;

Console.WriteLine("=== Beskar.Leases Core & Source-Generated Catalog Example ===");
Console.WriteLine();

var observer = new ConsoleLeaseObserver();
await using var sharedStore = new InMemoryLeaseStore();

await using var nodeA = LeaseManager.CreateBuilder()
   .WithOwnerId("api-node-a")
   .UseStore(sharedStore)
   .WithDefaultTtl(TimeSpan.FromSeconds(10))
   .WithAutoRenew(false)
   .AddObserver(observer)
   .Build();

await using var nodeB = LeaseManager.CreateBuilder()
   .WithOwnerId("api-node-b")
   .UseStore(sharedStore)
   .WithDefaultTtl(TimeSpan.FromSeconds(10))
   .WithAutoRenew(false)
   .Build();

Console.WriteLine($"[1] Source-generated catalog entries: {string.Join(", ", PlatformLeases.RegisteredLeases)}");

var guard = new FencingGuard();
var orderDescriptor = PlatformLeases.Order(42);

await using (var firstOrderLease = (await orderDescriptor.AcquireAsync(nodeA)).Success!)
{
   var accepted = guard.TryAccept(firstOrderLease.Resource, firstOrderLease.FencingToken);
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    Node A acquired {firstOrderLease.Resource} | fence #{firstOrderLease.FencingToken.Value} | guard accepted={accepted}"));

   var staleToken = firstOrderLease.FencingToken;
   await firstOrderLease.DisposeAsync();

   await using var secondOrderLease = (await orderDescriptor.AcquireAsync(nodeB)).Success!;
   var secondAccepted = guard.TryAccept(secondOrderLease.Resource, secondOrderLease.FencingToken);
   var zombieAccepted = guard.TryAccept(secondOrderLease.Resource, staleToken);
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    Node B acquired {secondOrderLease.Resource} | fence #{secondOrderLease.FencingToken.Value} | guard accepted={secondAccepted}, stale zombie #{staleToken.Value} rejected={!zombieAccepted}"));
}

Console.WriteLine();
Console.WriteLine("[2] Writer-fair Reader-Writer lock with atomic Upgrade and Downgrade...");

var tableDescriptor = PlatformLeases.OrdersTable;
await using (var readerA = (await tableDescriptor.AcquireReadAsync(nodeA)).Success!)
{
   await using (var readerB = (await tableDescriptor.AcquireReadAsync(nodeB)).Success!)
   {
      var blockedUpgrade = await readerA.UpgradeToWriteAsync();
      Console.WriteLine($"    Concurrent readers active (2); upgrade while another reader holds lock blocked={blockedUpgrade.Failed} ({blockedUpgrade.Error.Code})");
   }

   var upgraded = await readerA.UpgradeToWriteAsync();
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    Reader B released -> Node A atomically upgraded to {readerA.Mode} (fence #{upgraded.Success.Value})"));

   var downgraded = await readerA.DowngradeToReadAsync();
   await using var readerAfterDowngrade = (await tableDescriptor.AcquireReadAsync(nodeB)).Success!;
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    Node A downgraded to {readerA.Mode} (fence #{downgraded.Success.Value}) -> Node B immediately joined as {readerAfterDowngrade.Mode}"));
}

Console.WriteLine();
Console.WriteLine("[3] Re-entrant async flow, deadlock-free multi-lock, and counting semaphore...");

var reentryOptions = new LeaseAcquireOptions(AllowReentry: true);
var tenantSeats = PlatformLeases.Seats("acme-corp");

await using (var outer = (await tenantSeats.AcquireAsync(nodeA, reentryOptions)).Success!)
{
   await using var inner = (await tenantSeats.AcquireAsync(nodeA, reentryOptions)).Success!;
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    Re-entrant lease on {outer.Resource} shared fence #{outer.FencingToken.Value} == #{inner.FencingToken.Value}"));
}

LeaseResource[] pairAb = [PlatformLeases.Order(100).Resource, PlatformLeases.Order(200).Resource];
LeaseResource[] pairBa = [PlatformLeases.Order(200).Resource, PlatformLeases.Order(100).Resource];

var taskA = Task.Run(async () =>
{
   await using var multi = (await nodeA.AcquireAllAsync(pairAb)).Success!;
   return multi.Leases.Count;
});

var taskB = Task.Run(async () =>
{
   await using var multi = (await nodeB.AcquireAllAsync(pairBa)).Success!;
   return multi.Leases.Count;
});

var multiCounts = await Task.WhenAll(taskA, taskB);
Console.WriteLine(string.Create(
   CultureInfo.InvariantCulture,
   $"    Deadlock-free AcquireAllAsync completed cleanly for both nodes ({multiCounts[0]} + {multiCounts[1]} locks)"));

await using var p1 = (await PlatformLeases.StripeWorkers.AcquirePermitAsync(nodeA)).Success!;
await using var p2 = (await PlatformLeases.StripeWorkers.AcquirePermitAsync(nodeA)).Success!;
await using var p3 = (await PlatformLeases.StripeWorkers.AcquirePermitAsync(nodeB)).Success!;
var fourthPermit = await PlatformLeases.StripeWorkers.TryAcquireAsync(nodeB);
Console.WriteLine($"    Counting semaphore (max=3): 3 permits acquired, 4th rejected={fourthPermit.Failed} ({fourthPermit.Error.Code})");

Console.WriteLine();
Console.WriteLine("[4] Distributed barrier synchronization and leader election failover...");

var barrier = nodeA.CreateBarrier("deploy-wave-1", participantCount: 3);
var barrierResults = await Task.WhenAll(
   barrier.ArriveAndWaitAsync(phase: 1, TimeSpan.FromSeconds(5)).AsTask(),
   barrier.ArriveAndWaitAsync(phase: 1, TimeSpan.FromSeconds(5)).AsTask(),
   barrier.ArriveAndWaitAsync(phase: 1, TimeSpan.FromSeconds(5)).AsTask());

Console.WriteLine($"    DistributedBarrier released all 3 participants: {barrierResults.All(static r => r.IsSuccess)}");

await using var electionA = PlatformLeases.CreateCronSchedulerElection(nodeA, metadata: "region=eu-central");
await using var electionB = PlatformLeases.CreateCronSchedulerElection(nodeB, metadata: "region=eu-west");

var leaderAToken = FencingToken.Zero;
var leaderBToken = FencingToken.Zero;
var leaderAStepDown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var leaderBElected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

using var electionACts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
using var electionBCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

var runA = electionA.RunWhileLeaderAsync(async (lease, _) =>
{
   leaderAToken = lease.FencingToken;
   await leaderAStepDown.Task;
   await electionACts.CancelAsync();
}, electionACts.Token);

while (!electionA.IsLeader)
{
   await Task.Delay(5);
}

var runB = electionB.RunWhileLeaderAsync(async (lease, _) =>
{
   leaderBToken = lease.FencingToken;
   leaderBElected.TrySetResult();
   await electionBCts.CancelAsync();
}, electionBCts.Token);

leaderAStepDown.TrySetResult();
await leaderBElected.Task;
await Task.WhenAll(runA, runB);

Console.WriteLine(string.Create(
   CultureInfo.InvariantCulture,
   $"    Leader failover succeeded: Node A fence #{leaderAToken.Value} -> Node B fence #{leaderBToken.Value}"));

Console.WriteLine();
Console.WriteLine("[5] Bulk crash eviction via RevokeByOwnerAsync...");

_ = await PlatformLeases.OrderEvents(0).AcquireAsync(nodeB);
_ = await PlatformLeases.OrderEvents(1).AcquireAsync(nodeB);
var evicted = (await nodeA.RevokeByOwnerAsync("api-node-b")).Success;
Console.WriteLine(string.Create(
   CultureInfo.InvariantCulture,
   $"    Revoked {evicted} active lease(s) owned by api-node-b; observer captured {observer.EventCount} lifecycle event(s)."));
