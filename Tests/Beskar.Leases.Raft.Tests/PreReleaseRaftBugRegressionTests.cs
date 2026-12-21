using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Storage;
using Beskar.Networking.Raft;
using Beskar.Networking.Raft.Options;
using Beskar.Networking.Raft.Storage;
using Beskar.Networking.Raft.Transport;
using Beskar.Networking.Transports.Memory;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Raft.Tests;

public sealed class PreReleaseRaftBugRegressionTests
{
   [Test]
   public async Task RaftStateMachineForcesDeterministicSingleShardAndPreservesEvictedFloorAcrossSnapshots()
   {
      var clock = new AdvanceableTimeProvider(new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero));
      await using var smA = new RaftLeaseStateMachine(new InMemoryLeaseStoreOptions { ShardCount = 4, MaxTrackedResources = 1 }, clock);
      await using var smB = new RaftLeaseStateMachine(new InMemoryLeaseStoreOptions { ShardCount = 16, MaxTrackedResources = 1 }, clock);

      var k1 = LeaseResource.Global("raft-evict-1");
      var k2 = LeaseResource.Global("raft-evict-2");
      var k3 = LeaseResource.Global("raft-evict-3");
      var index = 0UL;
      var t0 = clock.GetUtcNow().UtcTicks;
      var highestK1Token = FencingToken.Zero;

      for (var i = 0; i < 4; i++)
      {
         var acqCmd = RaftLeaseWireProtocol.EncodeAcquire(
            new LeaseAcquireRequest(k1, LeaseMode.Exclusive, "n1", $"l-{i}", TimeSpan.FromSeconds(10)),
            t0);
         var repA = RaftLeaseWireProtocol.DecodeGrantReply((await smA.ApplyAsync(acqCmd, ++index)).Span);
         var repB = RaftLeaseWireProtocol.DecodeGrantReply((await smB.ApplyAsync(acqCmd, index)).Span);

         await Assert.That(repA.IsSuccess).IsTrue();
         await Assert.That(repB.IsSuccess).IsTrue();
         await Assert.That(repA.Success.FencingToken).IsEqualTo(repB.Success.FencingToken);
         highestK1Token = repA.Success.FencingToken;

         var relCmd = RaftLeaseWireProtocol.EncodeRelease(k1, $"l-{i}", highestK1Token);
         await smA.ApplyAsync(relCmd, ++index);
         await smB.ApplyAsync(relCmd, index);
      }

      var acqK2 = RaftLeaseWireProtocol.EncodeAcquire(
         new LeaseAcquireRequest(k2, LeaseMode.Exclusive, "n1", "l-k2", TimeSpan.FromSeconds(10)),
         t0);
      var k2A = RaftLeaseWireProtocol.DecodeGrantReply((await smA.ApplyAsync(acqK2, ++index)).Span);
      var k2B = RaftLeaseWireProtocol.DecodeGrantReply((await smB.ApplyAsync(acqK2, index)).Span);

      await Assert.That(k2A.IsSuccess).IsTrue();
      await Assert.That(k2B.IsSuccess).IsTrue();
      await Assert.That(k2A.Success.FencingToken).IsEqualTo(k2B.Success.FencingToken);
      await Assert.That(k2A.Success.FencingToken).IsGreaterThan(highestK1Token);

      var relK2 = RaftLeaseWireProtocol.EncodeRelease(k2, "l-k2", k2A.Success.FencingToken);
      await smA.ApplyAsync(relK2, ++index);
      await smB.ApplyAsync(relK2, index);

      var snapshot = await smA.TakeSnapshotAsync();
      await using var restored = new RaftLeaseStateMachine(new InMemoryLeaseStoreOptions { ShardCount = 8, MaxTrackedResources = 2 }, clock);
      await restored.RestoreSnapshotAsync(snapshot, index, 1UL);

      var acqK3 = RaftLeaseWireProtocol.EncodeAcquire(
         new LeaseAcquireRequest(k3, LeaseMode.Exclusive, "n1", "l-k3", TimeSpan.FromSeconds(10)),
         t0);
      var k3Restored = RaftLeaseWireProtocol.DecodeGrantReply((await restored.ApplyAsync(acqK3, ++index)).Span);

      await Assert.That(k3Restored.IsSuccess).IsTrue();
      await Assert.That(k3Restored.Success.FencingToken).IsGreaterThan(highestK1Token);
   }

   [Test]
   public async Task RaftStoreReleaseForceRevokeAndRevokeByOwnerRejectAlreadyExpiredLeasesOnIdleCluster()
   {
      var clock = new AdvanceableTimeProvider(new DateTimeOffset(2026, 7, 2, 0, 0, 0, TimeSpan.Zero));
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-raft-exp-{Guid.NewGuid():N}");
      var listener = new MemoryNetworkListener(ep, memOptions);
      var transport = new RaftNetworkTransport(listener, []);
      var options = new RaftNodeOptions
      {
         NodeId = "solo",
         Peers = [],
         ElectionTimeoutMin = TimeSpan.FromMilliseconds(60),
         ElectionTimeoutMax = TimeSpan.FromMilliseconds(120),
         HeartbeatInterval = TimeSpan.FromMilliseconds(20)
      };

      await using var sm = new RaftLeaseStateMachine(timeProvider: clock);
      await using var node = new RaftNode(options, new InMemoryRaftLogStorage(), sm, transport);
      await using var store = new RaftLeaseStore(node, sm, clock);

      await node.StartAsync();

      var deadline = Environment.TickCount64 + 5_000;

      while (!store.IsLeader && Environment.TickCount64 < deadline)
      {
         await Task.Delay(15);
      }

      await Assert.That(store.IsLeader).IsTrue();

      var r1 = LeaseResource.Global("raft-exp-rel");
      var r2 = LeaseResource.Global("raft-exp-force");
      var r3 = LeaseResource.Global("raft-exp-owner");

      var g1 = (await store.TryAcquireAsync(new LeaseAcquireRequest(r1, LeaseMode.Exclusive, "o1", "l1", TimeSpan.FromSeconds(5)))).Success;
      _ = (await store.TryAcquireAsync(new LeaseAcquireRequest(r2, LeaseMode.Exclusive, "o2", "l2", TimeSpan.FromSeconds(5)))).Success;
      _ = (await store.TryAcquireAsync(new LeaseAcquireRequest(r3, LeaseMode.Exclusive, "dead-owner", "l3", TimeSpan.FromSeconds(5)))).Success;

      clock.Advance(TimeSpan.FromSeconds(10));

      var releaseExpired = await store.ReleaseAsync(r1, g1.LeaseId, g1.FencingToken);
      var forceExpired = await store.ForceRevokeAsync(r2);
      var ownerExpired = await store.RevokeByOwnerAsync("dead-owner");

      await Assert.That(releaseExpired.Failed).IsTrue();
      await Assert.That(releaseExpired.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(forceExpired.IsSuccess).IsTrue();
      await Assert.That(forceExpired.Success).IsEqualTo(0);
      await Assert.That(ownerExpired.IsSuccess).IsTrue();
      await Assert.That(ownerExpired.Success!.Count).IsEqualTo(0);
   }

   [Test]
   [Arguments(-1L)]
   [Arguments(long.MinValue)]
   [Arguments(long.MaxValue)]
   public async Task StateMachineRejectsOutOfRangeTimestampsOnReleaseForceRevokeAndRevokeByOwner(long badTicks)
   {
      await using var sm = new RaftLeaseStateMachine();
      var res = LeaseResource.Global("bad-time-rel");

      var rel = RaftLeaseWireProtocol.EncodeRelease(res, "l", new FencingToken(1UL), badTicks);
      var force = RaftLeaseWireProtocol.EncodeForceRevoke(res, "l", badTicks);
      var owner = RaftLeaseWireProtocol.EncodeRevokeByOwner("o", badTicks);

      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply((await sm.ApplyAsync(rel, 1UL)).Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(RaftLeaseWireProtocol.DecodeLongReply((await sm.ApplyAsync(force, 2UL)).Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(RaftLeaseWireProtocol.DecodeResourcesReply((await sm.ApplyAsync(owner, 3UL)).Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   public async Task RaftStoreConvertsMidFlightLeaderDisposalTaskCanceledIntoNotLeaderOrUnavailableError()
   {
      string[] nodeIds = ["tc1", "tc2", "tc3"];
      var memOptions = new MemoryTransportOptions();
      var endpoints = nodeIds.ToDictionary(id => id, id => new MemoryEndPoint($"test-raft-tce-{id}-{Guid.NewGuid():N}"));

      var machines = new List<RaftLeaseStateMachine>();
      var nodes = new List<RaftNode>();
      var stores = new List<RaftLeaseStore>();

      try
      {
         for (var i = 0; i < nodeIds.Length; i++)
         {
            var id = nodeIds[i];
            var peers = nodeIds.Where(p => p != id).ToList();
            var peerEndpoints = peers.Select(p => new RaftPeerEndpoint(p, endpoints[p], () => new MemoryNetworkClient(memOptions))).ToList();
            var listener = new MemoryNetworkListener(endpoints[id], memOptions);
            var transport = new RaftNetworkTransport(listener, peerEndpoints);
            var options = new RaftNodeOptions
            {
               NodeId = id,
               Peers = peers,
               ElectionTimeoutMin = TimeSpan.FromMilliseconds(70),
               ElectionTimeoutMax = TimeSpan.FromMilliseconds(140),
               HeartbeatInterval = TimeSpan.FromMilliseconds(20)
            };

            var sm = new RaftLeaseStateMachine();
            var node = new RaftNode(options, new InMemoryRaftLogStorage(), sm, transport);
            var store = new RaftLeaseStore(node, sm);
            machines.Add(sm);
            nodes.Add(node);
            stores.Add(store);
         }

         for (var i = 0; i < nodes.Count; i++)
         {
            await nodes[i].StartAsync();
         }

         var leaderIdx = -1;
         var deadline = Environment.TickCount64 + 5_000;

         while (leaderIdx < 0 && Environment.TickCount64 < deadline)
         {
            for (var i = 0; i < stores.Count; i++)
            {
               if (stores[i].IsLeader)
               {
                  leaderIdx = i;
                  break;
               }
            }

            if (leaderIdx < 0)
            {
               await Task.Delay(15);
            }
         }

         await Assert.That(leaderIdx).IsGreaterThanOrEqualTo(0);

         var leaderNode = nodes[leaderIdx];
         var leaderStore = stores[leaderIdx];

         var inFlightTasks = new List<Task<Beskar.Memory.Results.Result<LeaseGrant, LeaseError>>>();

         for (var i = 0; i < 16; i++)
         {
            var req = new LeaseAcquireRequest(LeaseResource.Global($"tce-{i}"), LeaseMode.Exclusive, "o1", $"l-{i}", TimeSpan.FromSeconds(10));
            inFlightTasks.Add(leaderStore.TryAcquireAsync(req, CancellationToken.None).AsTask());
         }

         await leaderNode.DisposeAsync();
         var results = await Task.WhenAll(inFlightTasks);

         for (var i = 0; i < results.Length; i++)
         {
            if (results[i].Failed)
            {
               await Assert.That(results[i].Error.Code is LeaseErrorCode.NotLeader or LeaseErrorCode.StoreUnavailable or LeaseErrorCode.StoreDisposed).IsTrue();
            }
         }
      }
      finally
      {
         for (var i = 0; i < stores.Count; i++)
         {
            try { await stores[i].DisposeAsync(); } catch { }
            try { await nodes[i].DisposeAsync(); } catch { }
            try { await machines[i].DisposeAsync(); } catch { }
         }
      }
   }
}
