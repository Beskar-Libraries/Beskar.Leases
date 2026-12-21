using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Networking.Raft;
using Beskar.Networking.Raft.Options;
using Beskar.Networking.Raft.Storage;
using Beskar.Networking.Raft.Transport;
using Beskar.Networking.Transports.Memory;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Raft.Tests;

public sealed class RaftLeaseClusterTests
{
   [Test]
   public async Task ThreeNodeClusterReplicatesExclusiveRwUpgradeDowngradeSemaphoreSnapshotsAndFailover()
   {
      string[] nodeIds = ["r1", "r2", "r3"];
      var memOptions = new MemoryTransportOptions();
      var endpoints = nodeIds.ToDictionary(id => id, id => new MemoryEndPoint($"test-raft-{id}-{Guid.NewGuid():N}"));

      var nodes = new List<RaftNode>();
      var machines = new List<RaftLeaseStateMachine>();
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
               ElectionTimeoutMin = TimeSpan.FromMilliseconds(80),
               ElectionTimeoutMax = TimeSpan.FromMilliseconds(160),
               HeartbeatInterval = TimeSpan.FromMilliseconds(25)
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

         var leaderIdx = await WaitForLeaderAsync(stores, excludeIdx: -1);
         var followerIdx = (leaderIdx + 1) % stores.Count;
         var res = LeaseResource.Global("raft-singleton");

         await using var followerMgr = LeaseManager.CreateBuilder().WithOwnerId("f").UseStore(stores[followerIdx]).WithAutoRenew(false).Build();
         var followerAttempt = await followerMgr.TryAcquireAsync(res);
         await Assert.That(followerAttempt.Failed).IsTrue();
         await Assert.That(followerAttempt.Error.Code).IsEqualTo(LeaseErrorCode.NotLeader);

         var badValidation = await stores[leaderIdx].TryAcquireAsync(new LeaseAcquireRequest(new LeaseResource((LeaseResourceKind)99, "s", "k"), LeaseMode.Exclusive, "l", "id", TimeSpan.FromSeconds(10)));
         await Assert.That(badValidation.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);

         await using var leaderMgr = LeaseManager.CreateBuilder().WithOwnerId("l").UseStore(stores[leaderIdx]).WithAutoRenew(false).Build();
         var firstLease = (await leaderMgr.AcquireAsync(res, options: new LeaseAcquireOptions(Ttl: TimeSpan.FromMinutes(5)))).Success!;
         var renewed = await firstLease.RenewAsync(TimeSpan.FromMinutes(10));
         await Assert.That(renewed.IsSuccess).IsTrue();

         var table = LeaseResource.Table("public", "raft_table");
         await using (var rw = (await leaderMgr.AcquireAsync(table, LeaseMode.Read)).Success!)
         {
            var up = await rw.UpgradeToWriteAsync();
            var down = await rw.DowngradeToReadAsync();
            await Assert.That(up.IsSuccess).IsTrue();
            await Assert.That(down.IsSuccess).IsTrue();
            await Assert.That(down.Success).IsGreaterThan(up.Success);
         }

         var ownerRes = LeaseResource.Entity("job", "evict-me");
         _ = (await leaderMgr.AcquireAsync(ownerRes)).Success!;
         var byOwner = (await leaderMgr.ListByOwnerAsync("l")).Success!;
         await Assert.That(byOwner.Count).IsEqualTo(2);

         await WaitForSyncAsync(machines, machines[leaderIdx].LastAppliedIndex);

         var snapshotBytes = await machines[leaderIdx].TakeSnapshotAsync();
         await using var restoredSm = new RaftLeaseStateMachine();
         await restoredSm.RestoreSnapshotAsync(snapshotBytes, machines[leaderIdx].LastAppliedIndex, stores[leaderIdx].CurrentTerm);
         var restoredInspect = await restoredSm.InspectAsync(res);
         var restoredList = await restoredSm.ListActiveAsync();
         var restoredByOwner = await restoredSm.ListByOwnerAsync("l");

         await Assert.That(restoredInspect.Success!.Count).IsEqualTo(1);
         await Assert.That(restoredList.Success!.Count).IsEqualTo(2);
         await Assert.That(restoredByOwner.Success!.Count).IsEqualTo(2);

         var crashedIdx = leaderIdx;
         await nodes[crashedIdx].DisposeAsync();

         var newLeaderIdx = await WaitForLeaderAsync(stores, excludeIdx: crashedIdx);
         await using var newLeaderMgr = LeaseManager.CreateBuilder().WithOwnerId("l2").UseStore(stores[newLeaderIdx]).WithAutoRenew(false).Build();
         var stillHeld = await newLeaderMgr.TryAcquireAsync(res);
         var revoked = (await newLeaderMgr.RevokeByOwnerAsync("l")).Success;
         await using var postFailover = (await newLeaderMgr.AcquireAsync(res)).Success!;

         await Assert.That(stillHeld.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
         await Assert.That(revoked).IsEqualTo(2);
         await Assert.That(postFailover.FencingToken).IsGreaterThan(firstLease.FencingToken);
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
   }

   [Test]
   public async Task DisposedRaftStoreReturnsStoreDisposedAcrossAllOperations()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-raft-disp-{Guid.NewGuid():N}");
      var transport = new RaftNetworkTransport(new MemoryNetworkListener(ep, memOptions), []);
      var options = new RaftNodeOptions { NodeId = "solo", Peers = [] };

      await using var sm = new RaftLeaseStateMachine();
      await using var node = new RaftNode(options, new InMemoryRaftLogStorage(), sm, transport);
      var store = new RaftLeaseStore(node, sm);
      await store.DisposeAsync();
      await store.DisposeAsync();

      var res = LeaseResource.Global("disp");

      await Assert.That((await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(5)))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.RenewAsync(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ReleaseAsync(res, "l", new FencingToken(1UL))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.UpgradeAsync(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.DowngradeAsync(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(5))).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.InspectAsync(res)).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ListActiveAsync()).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ListByOwnerAsync("o")).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.ForceRevokeAsync(res)).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.RevokeByOwnerAsync("o")).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That((await store.PurgeExpiredAsync()).Error.Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That(await store.WaitForReleaseAsync(res, TimeSpan.FromMilliseconds(50))).IsFalse();
   }

   private static async Task<int> WaitForLeaderAsync(List<RaftLeaseStore> stores, int excludeIdx)
   {
      var deadline = Environment.TickCount64 + 6_000;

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

      throw new TimeoutException("Timed out waiting for Raft leader.");
   }

   private static async Task WaitForSyncAsync(List<RaftLeaseStateMachine> machines, ulong targetIndex)
   {
      var deadline = Environment.TickCount64 + 5_000;

      while (Environment.TickCount64 < deadline)
      {
         if (machines.All(m => m.LastAppliedIndex >= targetIndex))
         {
            return;
         }

         await Task.Delay(15);
      }
   }
}
