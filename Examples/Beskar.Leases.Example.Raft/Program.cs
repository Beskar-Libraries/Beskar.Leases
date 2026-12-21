using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Raft;
using Beskar.Networking.Raft;
using Beskar.Networking.Raft.Options;
using Beskar.Networking.Raft.Storage;
using Beskar.Networking.Raft.Transport;
using Beskar.Networking.Transports.Memory;

Console.WriteLine("=== Beskar.Leases Raft Consensus 3-Node Cluster Example ===");
Console.WriteLine();

string[] nodeIds = ["raft-1", "raft-2", "raft-3"];
var memOptions = new MemoryTransportOptions();
var endpoints = new Dictionary<string, MemoryEndPoint>(nodeIds.Length);

for (var i = 0; i < nodeIds.Length; i++)
{
   endpoints[nodeIds[i]] = new MemoryEndPoint($"beskar-leases-raft-ex-{nodeIds[i]}-{Guid.NewGuid():N}");
}

var nodes = new List<RaftNode>(nodeIds.Length);
var machines = new List<RaftLeaseStateMachine>(nodeIds.Length);
var stores = new List<RaftLeaseStore>(nodeIds.Length);

try
{
   for (var i = 0; i < nodeIds.Length; i++)
   {
      var id = nodeIds[i];
      var peers = new List<string>(nodeIds.Length - 1);
      var peerEndpoints = new List<RaftPeerEndpoint>(nodeIds.Length - 1);

      for (var j = 0; j < nodeIds.Length; j++)
      {
         if (i != j)
         {
            var peerId = nodeIds[j];
            peers.Add(peerId);
            peerEndpoints.Add(new RaftPeerEndpoint(peerId, endpoints[peerId], () => new MemoryNetworkClient(memOptions)));
         }
      }

      var listener = new MemoryNetworkListener(endpoints[id], memOptions);
      var transport = new RaftNetworkTransport(listener, peerEndpoints);
      var options = new RaftNodeOptions
      {
         NodeId = id,
         Peers = peers,
         ElectionTimeoutMin = TimeSpan.FromMilliseconds(80),
         ElectionTimeoutMax = TimeSpan.FromMilliseconds(160),
         HeartbeatInterval = TimeSpan.FromMilliseconds(25)
      };

      var stateMachine = new RaftLeaseStateMachine();
      var node = new RaftNode(options, new InMemoryRaftLogStorage(), stateMachine, transport);
      var store = new RaftLeaseStore(node, stateMachine);

      machines.Add(stateMachine);
      nodes.Add(node);
      stores.Add(store);
   }

   for (var i = 0; i < nodes.Count; i++)
   {
      await nodes[i].StartAsync();
   }

   var leaderIdx = await WaitForLeaderAsync(stores, excludeIdx: -1);
   var followerIdx = (leaderIdx + 1) % stores.Count;
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"[1] Elected Raft leader: {nodeIds[leaderIdx]} (term {stores[leaderIdx].CurrentTerm})"));

   var resource = LeaseResource.Global("cluster-primary-scheduler");

   await using var followerManager = LeaseManager.CreateBuilder()
      .WithOwnerId("follower-client")
      .UseRaftStore(nodes[followerIdx], machines[followerIdx])
      .WithAutoRenew(false)
      .Build();

   var followerAttempt = await followerManager.TryAcquireAsync(resource);
   Console.WriteLine($"[2] Follower write rejected safely: failed={followerAttempt.Failed} ({followerAttempt.Error.Code})");

   await using var leaderManager = LeaseManager.CreateBuilder()
      .WithOwnerId("leader-client")
      .UseRaftStore(nodes[leaderIdx], machines[leaderIdx])
      .WithAutoRenew(false)
      .Build();

   var firstLease = (await leaderManager.AcquireAsync(resource, options: new LeaseAcquireOptions(Ttl: TimeSpan.FromMinutes(5)))).Success!;
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"[3] Replicated exclusive lease on {resource} through Raft log (fence #{firstLease.FencingToken.Value})"));

   await WaitForSyncAsync(machines, machines[leaderIdx].LastAppliedIndex);
   var followerHolders = (await machines[followerIdx].InspectAsync(resource)).Success!;
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    Follower {nodeIds[followerIdx]} applied index #{machines[followerIdx].LastAppliedIndex}; sees {followerHolders.Count} active holder(s)"));

   var snapshot = await machines[leaderIdx].TakeSnapshotAsync();
   await using var catchUpMachine = new RaftLeaseStateMachine();
   await catchUpMachine.RestoreSnapshotAsync(snapshot, machines[leaderIdx].LastAppliedIndex, stores[leaderIdx].CurrentTerm);
   var restoredHolders = (await catchUpMachine.InspectAsync(resource)).Success!;
   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"[4] Binary snapshot compacted ({snapshot.Length} bytes) and restored onto 4th state machine ({restoredHolders.Count} active holder(s))"));

   var crashedIdx = leaderIdx;
   Console.WriteLine($"[5] Simulating crash of leader {nodeIds[crashedIdx]}...");
   await nodes[crashedIdx].DisposeAsync();

   var newLeaderIdx = await WaitForLeaderAsync(stores, excludeIdx: crashedIdx);
   await using var newLeaderManager = LeaseManager.CreateBuilder()
      .WithOwnerId("failover-client")
      .UseRaftStore(nodes[newLeaderIdx], machines[newLeaderIdx])
      .WithAutoRenew(false)
      .Build();

   var stillHeld = await newLeaderManager.TryAcquireAsync(resource);
   var revoked = (await newLeaderManager.ForceRevokeAsync(resource)).Success;
   await using var postFailover = (await newLeaderManager.AcquireAsync(resource)).Success!;

   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    New leader {nodeIds[newLeaderIdx]} (term {stores[newLeaderIdx].CurrentTerm}) preserved lock (alreadyHeld={stillHeld.Error.Code}), revoked={revoked}, granted fence #{postFailover.FencingToken.Value}"));
}
finally
{
   for (var i = 0; i < stores.Count; i++)
   {
      await stores[i].DisposeAsync();
      await nodes[i].DisposeAsync();
      await machines[i].DisposeAsync();
   }
}

static async Task<int> WaitForLeaderAsync(List<RaftLeaseStore> stores, int excludeIdx)
{
   var deadline = Environment.TickCount64 + 5_000;

   while (Environment.TickCount64 < deadline)
   {
      for (var i = 0; i < stores.Count; i++)
      {
         if (i != excludeIdx && stores[i].IsLeader)
         {
            return i;
         }
      }

      await Task.Delay(20);
   }

   throw new TimeoutException("Timed out waiting for Raft leader election.");
}

static async Task WaitForSyncAsync(List<RaftLeaseStateMachine> machines, ulong targetIndex)
{
   var deadline = Environment.TickCount64 + 5_000;

   while (Environment.TickCount64 < deadline)
   {
      var synced = true;

      for (var i = 0; i < machines.Count; i++)
      {
         if (machines[i].LastAppliedIndex < targetIndex)
         {
            synced = false;
            break;
         }
      }

      if (synced)
      {
         return;
      }

      await Task.Delay(15);
   }
}
