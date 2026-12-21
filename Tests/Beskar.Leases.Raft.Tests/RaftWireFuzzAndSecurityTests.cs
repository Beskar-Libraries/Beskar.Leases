using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Raft.Tests;

public sealed class RaftWireFuzzAndSecurityTests
{
   [Test]
   [Arguments(RaftLeaseWireProtocol.OpAcquire)]
   [Arguments(RaftLeaseWireProtocol.OpRenew)]
   [Arguments(RaftLeaseWireProtocol.OpRelease)]
   [Arguments(RaftLeaseWireProtocol.OpForceRevoke)]
   [Arguments(RaftLeaseWireProtocol.OpPurgeExpired)]
   [Arguments(RaftLeaseWireProtocol.OpUpgrade)]
   [Arguments(RaftLeaseWireProtocol.OpDowngrade)]
   [Arguments(RaftLeaseWireProtocol.OpRevokeByOwner)]
   public async Task EveryTruncatedPrefixOfEveryEncodedRaftCommandReturnsCorruptedDataSafely(byte opcode)
   {
      await using var sm = new RaftLeaseStateMachine();
      var res = LeaseResource.Entity("order", "fuzz-1");
      var now = DateTimeOffset.UtcNow.UtcTicks;

      var fullCommand = opcode switch
      {
         RaftLeaseWireProtocol.OpAcquire => RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "owner", "lease", TimeSpan.FromSeconds(30), 1, "meta"), now),
         RaftLeaseWireProtocol.OpRenew => RaftLeaseWireProtocol.EncodeRenew(res, "lease", new FencingToken(1UL), TimeSpan.FromSeconds(30), now),
         RaftLeaseWireProtocol.OpRelease => RaftLeaseWireProtocol.EncodeRelease(res, "lease", new FencingToken(1UL)),
         RaftLeaseWireProtocol.OpForceRevoke => RaftLeaseWireProtocol.EncodeForceRevoke(res, "lease"),
         RaftLeaseWireProtocol.OpPurgeExpired => RaftLeaseWireProtocol.EncodePurge(now),
         RaftLeaseWireProtocol.OpUpgrade => RaftLeaseWireProtocol.EncodeUpgrade(res, "lease", new FencingToken(1UL), TimeSpan.FromSeconds(30), now),
         RaftLeaseWireProtocol.OpDowngrade => RaftLeaseWireProtocol.EncodeDowngrade(res, "lease", new FencingToken(1UL), TimeSpan.FromSeconds(30), now),
         RaftLeaseWireProtocol.OpRevokeByOwner => RaftLeaseWireProtocol.EncodeRevokeByOwner("owner"),
         _ => throw new InvalidOperationException()
      };

      var sentinelCmd = RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(LeaseResource.Global("sentinel"), LeaseMode.Exclusive, "keep", "lk", TimeSpan.FromMinutes(5)), now);
      var sentinelReply = await sm.ApplyAsync(sentinelCmd, 1UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(sentinelReply.Span).IsSuccess).IsTrue();

      var logIndex = 2UL;

      for (var cut = 0; cut < fullCommand.Length; cut++)
      {
         var reply = await sm.ApplyAsync(fullCommand.AsMemory(0, cut), logIndex++);
         var decoded = RaftLeaseWireProtocol.DecodeVoidReply(reply.Span);
         await Assert.That(decoded.Failed).IsTrue();
         await Assert.That(decoded.Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      await Assert.That(sm.ActiveHolderCount).IsEqualTo(1);
   }

   [Test]
   [MatrixDataSource]
   public async Task StateMachineEnforcesCrossModeCompatibilityDeterministically(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode firstMode,
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode secondMode,
      [Matrix(1, 2, 4)] int semaphoreLimit)
   {
      await using var sm = new RaftLeaseStateMachine();
      var res = LeaseResource.Global($"raft-m-{firstMode.ToFastString()}-{secondMode.ToFastString()}-{semaphoreLimit.ToString(CultureInfo.InvariantCulture)}");
      var now = DateTimeOffset.UtcNow.UtcTicks;

      var c1 = RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, firstMode, "o1", "l1", TimeSpan.FromMinutes(5), semaphoreLimit), now);
      var c2 = RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, secondMode, "o2", "l2", TimeSpan.FromMinutes(5), semaphoreLimit), now);

      var r1 = RaftLeaseWireProtocol.DecodeGrantReply((await sm.ApplyAsync(c1, 1UL)).Span);
      var r2 = RaftLeaseWireProtocol.DecodeGrantReply((await sm.ApplyAsync(c2, 2UL)).Span);

      var expectedSecond =
         (firstMode == LeaseMode.Read && secondMode == LeaseMode.Read)
         || (firstMode == LeaseMode.Semaphore && secondMode == LeaseMode.Semaphore && semaphoreLimit >= 2);

      await Assert.That(r1.IsSuccess).IsTrue();
      await Assert.That(r2.IsSuccess).IsEqualTo(expectedSecond);
   }

   [Test]
   [MatrixDataSource]
   public async Task SnapshotRoundTripPreservesStateAndMonotonicFencingAcrossKindsAndModes(
      [Matrix(LeaseResourceKind.Global, LeaseResourceKind.Entity, LeaseResourceKind.Table, LeaseResourceKind.Partition, LeaseResourceKind.Tenant)] LeaseResourceKind kind,
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode mode)
   {
      await using var source = new RaftLeaseStateMachine();
      var res = new LeaseResource(kind, "snap-scope", $"k-{mode.ToFastString()}");
      var now = DateTimeOffset.UtcNow.UtcTicks;

      var cmd = RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, mode, "o1", "l1", TimeSpan.FromMinutes(5), 3, "snap-meta"), now);
      var firstGrant = RaftLeaseWireProtocol.DecodeGrantReply((await source.ApplyAsync(cmd, 1UL)).Span).Success;

      var snapshot = await source.TakeSnapshotAsync();
      await using var target = new RaftLeaseStateMachine();
      await target.RestoreSnapshotAsync(snapshot, 1UL, 1UL);

      var inspected = (await target.InspectAsync(res)).Success!;
      await Assert.That(inspected.Count).IsEqualTo(1);
      await Assert.That(inspected[0].FencingToken).IsEqualTo(firstGrant.FencingToken);
      await Assert.That(inspected[0].Metadata).IsEqualTo("snap-meta");

      var relCmd = RaftLeaseWireProtocol.EncodeRelease(res, firstGrant.LeaseId, firstGrant.FencingToken);
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply((await target.ApplyAsync(relCmd, 2UL)).Span).IsSuccess).IsTrue();

      var nextCmd = RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, mode, "o2", "l2", TimeSpan.FromMinutes(5), 3), now);
      var secondGrant = RaftLeaseWireProtocol.DecodeGrantReply((await target.ApplyAsync(nextCmd, 3UL)).Span).Success;
      await Assert.That(secondGrant.FencingToken).IsGreaterThan(firstGrant.FencingToken);
   }

   [Test]
   [Arguments((byte)0)]
   [Arguments((byte)4)]
   [Arguments((byte)255)]
   public async Task StateMachineRejectsCorruptedModeByteInAcquireCommand(byte badMode)
   {
      await using var sm = new RaftLeaseStateMachine();
      var res = LeaseResource.Global("badmode");
      var bytes = RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o", "l", TimeSpan.FromMinutes(5)), DateTimeOffset.UtcNow.UtcTicks);
      var modeOffset = 1 + 8 + 1 + 4 + "global".Length + 4 + "badmode".Length;
      bytes[modeOffset] = badMode;

      var reply = await sm.ApplyAsync(bytes, 1UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(reply.Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   [Arguments((byte)0)]
   [Arguments((byte)9)]
   [Arguments((byte)250)]
   public async Task StateMachineRejectsUnknownOpcodesCleanly(byte unknownOp)
   {
      await using var sm = new RaftLeaseStateMachine();
      var reply = await sm.ApplyAsync(new byte[] { unknownOp, 1, 2, 3 }, 1UL);

      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(reply.Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }
}
