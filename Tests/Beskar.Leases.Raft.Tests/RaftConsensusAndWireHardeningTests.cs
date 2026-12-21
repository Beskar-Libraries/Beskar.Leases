using System.Buffers.Binary;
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

public sealed class RaftConsensusAndWireHardeningTests
{
   [Test]
   public async Task WaitForReleaseOnLeaderDoesNotCauseFollowerDivergenceWithConcurrentReaders()
   {
      var clock = new FixedTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
      await using var leaderSm = new RaftLeaseStateMachine(timeProvider: clock);
      await using var followerSm = new RaftLeaseStateMachine(timeProvider: clock);

      var res = LeaseResource.Table("public", "orders");
      var nowTicks = clock.GetUtcNow().UtcTicks;

      var firstReadCmd = RaftLeaseWireProtocol.EncodeAcquire(
         new LeaseAcquireRequest(res, LeaseMode.Read, "reader-1", "r1", TimeSpan.FromMinutes(5)),
         nowTicks);

      var leaderFirst = RaftLeaseWireProtocol.DecodeGrantReply((await leaderSm.ApplyAsync(firstReadCmd, 1UL)).Span);
      var followerFirst = RaftLeaseWireProtocol.DecodeGrantReply((await followerSm.ApplyAsync(firstReadCmd, 1UL)).Span);

      await Assert.That(leaderFirst.IsSuccess).IsTrue();
      await Assert.That(followerFirst.IsSuccess).IsTrue();

      using var waiterCts = new CancellationTokenSource();
      var exclusiveWaiter = leaderSm.LocalStore.WaitForReleaseAsync(res, TimeSpan.FromSeconds(5), LeaseMode.Exclusive, waiterCts.Token).AsTask();

      var secondReadCmd = RaftLeaseWireProtocol.EncodeAcquire(
         new LeaseAcquireRequest(res, LeaseMode.Read, "reader-2", "r2", TimeSpan.FromMinutes(5)),
         nowTicks);

      var leaderSecond = RaftLeaseWireProtocol.DecodeGrantReply((await leaderSm.ApplyAsync(secondReadCmd, 2UL)).Span);
      var followerSecond = RaftLeaseWireProtocol.DecodeGrantReply((await followerSm.ApplyAsync(secondReadCmd, 2UL)).Span);

      waiterCts.Cancel();

      try
      {
         await exclusiveWaiter;
      }
      catch (OperationCanceledException)
      {
      }

      await Assert.That(leaderSecond.IsSuccess).IsTrue();
      await Assert.That(followerSecond.IsSuccess).IsTrue();
      await Assert.That(leaderSecond.Success.FencingToken).IsEqualTo(followerSecond.Success.FencingToken);
      await Assert.That(leaderSm.ActiveHolderCount).IsEqualTo(2);
      await Assert.That(followerSm.ActiveHolderCount).IsEqualTo(2);
   }

   [Test]
   public async Task SnapshotUsesReplicatedTimestampDeterministicallyAcrossSkewedClocks()
   {
      var t0 = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
      var leaderClock = new FixedTimeProvider(t0);
      var skewedFollowerClock = new FixedTimeProvider(t0.AddHours(2));

      await using var leaderSm = new RaftLeaseStateMachine(timeProvider: leaderClock);
      await using var followerSm = new RaftLeaseStateMachine(timeProvider: skewedFollowerClock);

      var res = LeaseResource.Entity("order", "skew-1");
      var cmd = RaftLeaseWireProtocol.EncodeAcquire(
         new LeaseAcquireRequest(res, LeaseMode.Exclusive, "node-1", "l1", TimeSpan.FromMinutes(5)),
         t0.UtcTicks);

      var leaderReply = RaftLeaseWireProtocol.DecodeGrantReply((await leaderSm.ApplyAsync(cmd, 1UL)).Span);
      var followerReply = RaftLeaseWireProtocol.DecodeGrantReply((await followerSm.ApplyAsync(cmd, 1UL)).Span);

      await Assert.That(leaderReply.IsSuccess).IsTrue();
      await Assert.That(followerReply.IsSuccess).IsTrue();

      var leaderSnapshot = await leaderSm.TakeSnapshotAsync();
      var followerSnapshot = await followerSm.TakeSnapshotAsync();

      await using var restoredFromLeader = new RaftLeaseStateMachine(timeProvider: leaderClock);
      await using var restoredFromFollower = new RaftLeaseStateMachine(timeProvider: leaderClock);

      await restoredFromLeader.RestoreSnapshotAsync(leaderSnapshot, 1UL, 1UL);
      await restoredFromFollower.RestoreSnapshotAsync(followerSnapshot, 1UL, 1UL);

      var leaderHolders = (await restoredFromLeader.InspectAsync(res)).Success!;
      var followerHolders = (await restoredFromFollower.InspectAsync(res)).Success!;

      await Assert.That(leaderHolders.Count).IsEqualTo(1);
      await Assert.That(followerHolders.Count).IsEqualTo(1);
      await Assert.That(followerHolders[0].FencingToken).IsEqualTo(leaderHolders[0].FencingToken);
      await Assert.That(followerHolders[0].ExpiresAtUtc).IsEqualTo(leaderHolders[0].ExpiresAtUtc);

      var backwardSkewRenew = RaftLeaseWireProtocol.EncodeRenew(
         res,
         leaderReply.Success.LeaseId,
         leaderReply.Success.FencingToken,
         TimeSpan.FromMinutes(1),
         t0.AddSeconds(-30).UtcTicks);

      var renewReply = RaftLeaseWireProtocol.DecodeLongReply((await restoredFromFollower.ApplyAsync(backwardSkewRenew, 2UL)).Span);
      await Assert.That(renewReply.IsSuccess).IsTrue();
      await Assert.That(renewReply.Success).IsEqualTo(t0.AddMinutes(1).UtcTicks);
   }

   [Test]
   [Arguments(-1L)]
   [Arguments(long.MinValue)]
   [Arguments(long.MaxValue)]
   public async Task StateMachineRejectsOutOfRangeTimestampsWithoutThrowing(long badTicks)
   {
      await using var sm = new RaftLeaseStateMachine();
      var res = LeaseResource.Global("bad-time");

      var acq = RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)), badTicks);
      var renew = RaftLeaseWireProtocol.EncodeRenew(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10), badTicks);
      var upgrade = RaftLeaseWireProtocol.EncodeUpgrade(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10), badTicks);
      var downgrade = RaftLeaseWireProtocol.EncodeDowngrade(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10), badTicks);
      var purge = RaftLeaseWireProtocol.EncodePurge(badTicks);

      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply((await sm.ApplyAsync(acq, 1UL)).Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(RaftLeaseWireProtocol.DecodeLongReply((await sm.ApplyAsync(renew, 2UL)).Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply((await sm.ApplyAsync(upgrade, 3UL)).Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply((await sm.ApplyAsync(downgrade, 4UL)).Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(RaftLeaseWireProtocol.DecodeLongReply((await sm.ApplyAsync(purge, 5UL)).Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   public async Task StateMachineRejectsTrailingBytesOnAllCommandOpcodes()
   {
      await using var sm = new RaftLeaseStateMachine();
      var res = LeaseResource.Entity("order", "trail");
      var now = DateTimeOffset.UtcNow.UtcTicks;

      byte[][] commands =
      [
         RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10)), now),
         RaftLeaseWireProtocol.EncodeRenew(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10), now),
         RaftLeaseWireProtocol.EncodeRelease(res, "l", new FencingToken(1UL)),
         RaftLeaseWireProtocol.EncodeForceRevoke(res, "l"),
         RaftLeaseWireProtocol.EncodePurge(now),
         RaftLeaseWireProtocol.EncodeUpgrade(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10), now),
         RaftLeaseWireProtocol.EncodeDowngrade(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10), now),
         RaftLeaseWireProtocol.EncodeRevokeByOwner("o")
      ];

      for (var i = 0; i < commands.Length; i++)
      {
         byte[] padded = [.. commands[i], 0x42];
         var reply = await sm.ApplyAsync(padded, (ulong)(i + 1));
         await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(reply.Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }
   }

   [Test]
   public async Task WireProtocolRejectsInvalidGrantFieldsErrorCodesAndTrailingBytes()
   {
      var res = LeaseResource.Entity("order", "wire");
      var now = new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);
      var validGrant = new LeaseGrant(res, LeaseMode.Exclusive, "o1", "l1", new FencingToken(7UL), now, now.AddSeconds(30), 1, 1);
      var grantBytes = RaftLeaseWireProtocol.EncodeGrantReply(validGrant);

      byte[] paddedGrant = [.. grantBytes, 0x01];
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(paddedGrant).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var fixedTailOffset = grantBytes.Length - 32;

      var zeroToken = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteUInt64LittleEndian(zeroToken.AsSpan(fixedTailOffset, 8), 0UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(zeroToken).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var negativeAcquired = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteInt64LittleEndian(negativeAcquired.AsSpan(fixedTailOffset + 8, 8), -1L);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(negativeAcquired).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var overflowExpires = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteInt64LittleEndian(overflowExpires.AsSpan(fixedTailOffset + 16, 8), long.MaxValue);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(overflowExpires).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var zeroActive = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteInt32LittleEndian(zeroActive.AsSpan(fixedTailOffset + 24, 4), 0);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(zeroActive).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var zeroMaxConc = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteInt32LittleEndian(zeroMaxConc.AsSpan(fixedTailOffset + 28, 4), 0);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(zeroMaxConc).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      byte[] paddedLong = [.. RaftLeaseWireProtocol.EncodeLongReply(42L), 0x00];
      await Assert.That(RaftLeaseWireProtocol.DecodeLongReply(paddedLong).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      byte[] paddedOk = [.. RaftLeaseWireProtocol.EncodeOkReply(), 0x00];
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(paddedOk).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      byte[] paddedRes = [.. RaftLeaseWireProtocol.EncodeResourcesReply([res]), 0x00];
      await Assert.That(RaftLeaseWireProtocol.DecodeResourcesReply(paddedRes).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var badErrorCode = RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.AlreadyHeld(res));
      badErrorCode[1] = 250;
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(badErrorCode).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      byte[] paddedError = [.. RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.AlreadyHeld(res)), 0x99];
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(paddedError).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var oversizedCountPayload = new byte[100];
      oversizedCountPayload[0] = 1;
      BinaryPrimitives.WriteInt32LittleEndian(oversizedCountPayload.AsSpan(1, 4), 50);
      await Assert.That(RaftLeaseWireProtocol.DecodeResourcesReply(oversizedCountPayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   public async Task ThreeNodeClusterStaysConsistentWhenExclusiveWaiterIsParkedOnLeader()
   {
      string[] nodeIds = ["c1", "c2", "c3"];
      var memOptions = new MemoryTransportOptions();
      var endpoints = nodeIds.ToDictionary(id => id, id => new MemoryEndPoint($"test-raft-cons-{id}-{Guid.NewGuid():N}"));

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

         var leaderIdx = await WaitForLeaderAsync(stores);
         var res = LeaseResource.Table("public", "cluster-rw");

         await using var leaderMgr = LeaseManager.CreateBuilder().WithOwnerId("leader-client").UseStore(stores[leaderIdx]).WithAutoRenew(false).Build();
         await using var reader1 = (await leaderMgr.AcquireAsync(res, LeaseMode.Read, options: new LeaseAcquireOptions(Ttl: TimeSpan.FromMinutes(5)))).Success!;

         using var waiterCts = new CancellationTokenSource();
         var waiter = stores[leaderIdx].WaitForReleaseAsync(res, TimeSpan.FromSeconds(5), LeaseMode.Exclusive, waiterCts.Token).AsTask();

         await using var reader2 = (await leaderMgr.AcquireAsync(res, LeaseMode.Read, options: new LeaseAcquireOptions(Ttl: TimeSpan.FromMinutes(5)))).Success!;
         await WaitForSyncAsync(machines, machines[leaderIdx].LastAppliedIndex);

         waiterCts.Cancel();

         try
         {
            await waiter;
         }
         catch (OperationCanceledException)
         {
         }

         var expectedTokens = (await machines[leaderIdx].InspectAsync(res)).Success!.Select(s => s.FencingToken).OrderBy(t => t.Value).ToList();
         await Assert.That(expectedTokens.Count).IsEqualTo(2);

         for (var i = 0; i < machines.Count; i++)
         {
            var replicaTokens = (await machines[i].InspectAsync(res)).Success!.Select(s => s.FencingToken).OrderBy(t => t.Value).ToList();
            await Assert.That(replicaTokens.SequenceEqual(expectedTokens)).IsTrue();
         }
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

   private static async Task<int> WaitForLeaderAsync(List<RaftLeaseStore> stores)
   {
      var deadline = Environment.TickCount64 + 6_000;

      while (Environment.TickCount64 < deadline)
      {
         for (var i = 0; i < stores.Count; i++)
         {
            if (stores[i].IsLeader)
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
