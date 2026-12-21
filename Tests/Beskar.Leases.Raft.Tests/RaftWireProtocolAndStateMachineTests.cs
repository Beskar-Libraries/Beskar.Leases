using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Raft.Tests;

public sealed class RaftWireProtocolAndStateMachineTests
{
   [Test]
   public async Task GrantLongVoidResourcesAndErrorRepliesRoundTripAndRejectEveryTruncation()
   {
      var res = LeaseResource.Entity("order", "raft-1");
      var now = new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);
      var grant = new LeaseGrant(res, LeaseMode.Exclusive, "n1", "l1", new FencingToken(9UL), now, now.AddSeconds(30), 1, 1);

      var grantBytes = RaftLeaseWireProtocol.EncodeGrantReply(grant);
      var decodedGrant = RaftLeaseWireProtocol.DecodeGrantReply(grantBytes);
      await Assert.That(decodedGrant.IsSuccess).IsTrue();
      await Assert.That(decodedGrant.Success).IsEqualTo(grant);

      for (var cut = 0; cut < grantBytes.Length; cut++)
      {
         var truncated = RaftLeaseWireProtocol.DecodeGrantReply(grantBytes.AsSpan(0, cut));
         await Assert.That(truncated.Failed).IsTrue();
         await Assert.That(truncated.Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      var longBytes = RaftLeaseWireProtocol.EncodeLongReply(123456789L);
      var decodedLong = RaftLeaseWireProtocol.DecodeLongReply(longBytes);
      await Assert.That(decodedLong.Success).IsEqualTo(123456789L);

      for (var cut = 0; cut < longBytes.Length; cut++)
      {
         await Assert.That(RaftLeaseWireProtocol.DecodeLongReply(longBytes.AsSpan(0, cut)).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      var okBytes = RaftLeaseWireProtocol.EncodeOkReply();
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(okBytes).IsSuccess).IsTrue();
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply([]).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var resBytes = RaftLeaseWireProtocol.EncodeResourcesReply([res, LeaseResource.Global("g")]);
      var decodedRes = RaftLeaseWireProtocol.DecodeResourcesReply(resBytes);
      await Assert.That(decodedRes.Success!.Count).IsEqualTo(2);

      for (var cut = 0; cut < resBytes.Length; cut++)
      {
         await Assert.That(RaftLeaseWireProtocol.DecodeResourcesReply(resBytes.AsSpan(0, cut)).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      var errBytes = RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.AlreadyHeld(res));
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(RaftLeaseWireProtocol.DecodeLongReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(RaftLeaseWireProtocol.DecodeResourcesReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
   }

   [Test]
   [Arguments((byte)0)]
   [Arguments((byte)4)]
   [Arguments((byte)255)]
   public async Task DecodeGrantReplyRejectsInvalidModeByte(byte badMode)
   {
      var res = LeaseResource.Global("m");
      var now = DateTimeOffset.UtcNow;
      var payload = RaftLeaseWireProtocol.EncodeGrantReply(new LeaseGrant(res, LeaseMode.Exclusive, "o", "l", new FencingToken(1UL), now, now.AddSeconds(5), 1, 1));
      var modeOffset = 1 + 1 + 4 + "global".Length + 4 + "m".Length;
      payload[modeOffset] = badMode;

      var decoded = RaftLeaseWireProtocol.DecodeGrantReply(payload);
      await Assert.That(decoded.Failed).IsTrue();
      await Assert.That(decoded.Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   [Arguments(-1)]
   [Arguments(int.MinValue)]
   [Arguments(100000)]
   [Arguments(int.MaxValue)]
   public async Task DecodeResourcesReplyRejectsHostileCounts(int hostileCount)
   {
      var payload = new byte[5];
      payload[0] = 1;
      BitConverter.TryWriteBytes(payload.AsSpan(1, 4), hostileCount);

      var decoded = RaftLeaseWireProtocol.DecodeResourcesReply(payload);
      await Assert.That(decoded.Failed).IsTrue();
      await Assert.That(decoded.Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   public async Task StateMachineAppliesAllEightOpcodesAndRejectsCorruptOrTruncatedCommands()
   {
      await using var sm = new RaftLeaseStateMachine();
      var res = LeaseResource.Table("public", "orders");
      var nowTicks = DateTimeOffset.UtcNow.UtcTicks;

      var emptyReply = await sm.ApplyAsync(ReadOnlyMemory<byte>.Empty, 1UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(emptyReply.Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var unknownReply = await sm.ApplyAsync(new byte[] { 250 }, 2UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(unknownReply.Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var acqCmd = RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(res, LeaseMode.Read, "n1", "l1", TimeSpan.FromSeconds(30)), nowTicks);
      var acqReply = await sm.ApplyAsync(acqCmd, 3UL);
      var readGrant = RaftLeaseWireProtocol.DecodeGrantReply(acqReply.Span).Success;
      await Assert.That(readGrant.Mode).IsEqualTo(LeaseMode.Read);
      await Assert.That(sm.ActiveHolderCount).IsEqualTo(1);

      var renewCmd = RaftLeaseWireProtocol.EncodeRenew(res, readGrant.LeaseId, readGrant.FencingToken, TimeSpan.FromSeconds(60), nowTicks);
      var renewReply = await sm.ApplyAsync(renewCmd, 4UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeLongReply(renewReply.Span).IsSuccess).IsTrue();

      var upCmd = RaftLeaseWireProtocol.EncodeUpgrade(res, readGrant.LeaseId, readGrant.FencingToken, TimeSpan.FromSeconds(60), nowTicks);
      var upReply = await sm.ApplyAsync(upCmd, 5UL);
      var writeGrant = RaftLeaseWireProtocol.DecodeGrantReply(upReply.Span).Success;
      await Assert.That(writeGrant.Mode).IsEqualTo(LeaseMode.Exclusive);

      var downCmd = RaftLeaseWireProtocol.EncodeDowngrade(res, writeGrant.LeaseId, writeGrant.FencingToken, TimeSpan.FromSeconds(60), nowTicks);
      var downReply = await sm.ApplyAsync(downCmd, 6UL);
      var backGrant = RaftLeaseWireProtocol.DecodeGrantReply(downReply.Span).Success;
      await Assert.That(backGrant.Mode).IsEqualTo(LeaseMode.Read);

      var relCmd = RaftLeaseWireProtocol.EncodeRelease(res, backGrant.LeaseId, backGrant.FencingToken);
      var relReply = await sm.ApplyAsync(relCmd, 7UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(relReply.Span).IsSuccess).IsTrue();

      var r2 = LeaseResource.Global("rev-target");
      var acq2 = await sm.ApplyAsync(RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(r2, LeaseMode.Exclusive, "dead", "ld1", TimeSpan.FromSeconds(30)), nowTicks), 8UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(acq2.Span).IsSuccess).IsTrue();

      var revokeOwnerReply = await sm.ApplyAsync(RaftLeaseWireProtocol.EncodeRevokeByOwner("dead"), 9UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeResourcesReply(revokeOwnerReply.Span).Success!.Count).IsEqualTo(1);

      var acq3 = await sm.ApplyAsync(RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(r2, LeaseMode.Exclusive, "o2", "l2", TimeSpan.FromSeconds(10)), nowTicks), 10UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeGrantReply(acq3.Span).IsSuccess).IsTrue();

      var forceReply = await sm.ApplyAsync(RaftLeaseWireProtocol.EncodeForceRevoke(r2, null), 11UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeLongReply(forceReply.Span).Success).IsEqualTo(1L);

      _ = await sm.ApplyAsync(RaftLeaseWireProtocol.EncodeAcquire(new LeaseAcquireRequest(r2, LeaseMode.Exclusive, "o3", "l3", TimeSpan.FromSeconds(5)), nowTicks), 12UL);
      var purgeReply = await sm.ApplyAsync(RaftLeaseWireProtocol.EncodePurge(nowTicks + TimeSpan.FromSeconds(20).Ticks), 13UL);
      await Assert.That(RaftLeaseWireProtocol.DecodeLongReply(purgeReply.Span).Success).IsEqualTo(1L);
      await Assert.That(sm.LastAppliedIndex).IsEqualTo(13UL);
   }

   [Test]
   [Arguments(RaftLeaseWireProtocol.OpAcquire)]
   [Arguments(RaftLeaseWireProtocol.OpRenew)]
   [Arguments(RaftLeaseWireProtocol.OpRelease)]
   [Arguments(RaftLeaseWireProtocol.OpForceRevoke)]
   [Arguments(RaftLeaseWireProtocol.OpPurgeExpired)]
   [Arguments(RaftLeaseWireProtocol.OpUpgrade)]
   [Arguments(RaftLeaseWireProtocol.OpDowngrade)]
   [Arguments(RaftLeaseWireProtocol.OpRevokeByOwner)]
   public async Task StateMachineRejectsTruncatedSingleByteCommandForEveryOpcode(byte opcode)
   {
      await using var sm = new RaftLeaseStateMachine();
      var reply = await sm.ApplyAsync(new byte[] { opcode }, 1UL);

      await Assert.That(RaftLeaseWireProtocol.DecodeVoidReply(reply.Span).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   public async Task StateMachineRestoreSnapshotThrowsFailClosedOnCorruptedPayload()
   {
      await using var sm = new RaftLeaseStateMachine();
      var garbage = new byte[] { 0xDE, 0xAD, 0xBE, 0xEF, 0x01 };

      await Assert.That(async () => await sm.RestoreSnapshotAsync(garbage, 5UL, 1UL))
         .Throws<InvalidOperationException>();
   }
}
