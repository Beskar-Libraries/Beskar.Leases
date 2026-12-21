using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Mqtt.Tests;

public sealed class MqttWireProtocolAndOptionsTests
{
   [Test]
   [Arguments("", "beskar/rel/", "beskar/rep/", 5)]
   [Arguments("   ", "beskar/rel/", "beskar/rep/", 5)]
   [Arguments("beskar/#/cmd", "beskar/rel/", "beskar/rep/", 5)]
   [Arguments("beskar/+/cmd", "beskar/rel/", "beskar/rep/", 5)]
   [Arguments("beskar/\0cmd", "beskar/rel/", "beskar/rep/", 5)]
   [Arguments("beskar/cmd", "", "beskar/rep/", 5)]
   [Arguments("beskar/cmd", "beskar/+/rel/", "beskar/rep/", 5)]
   [Arguments("beskar/cmd", "beskar/#/rel/", "beskar/rep/", 5)]
   [Arguments("beskar/cmd", "beskar/rel/", "", 5)]
   [Arguments("beskar/cmd", "beskar/rel/", "beskar/#/rep/", 5)]
   [Arguments("beskar/cmd", "beskar/rel/", "beskar/+/rep/", 5)]
   [Arguments("beskar/cmd", "beskar/rel/", "beskar/rep/", 0)]
   [Arguments("beskar/cmd", "beskar/rel/", "beskar/rep/", -10)]
   public async Task InvalidMqttLeaseOptionsFailValidation(
      string cmdTopic,
      string relPrefix,
      string repPrefix,
      int timeoutSeconds)
   {
      var options = new MqttLeaseOptions
      {
         CommandTopic = cmdTopic,
         ReleaseTopicPrefix = relPrefix,
         ReplyTopicPrefix = repPrefix,
         RequestTimeout = TimeSpan.FromSeconds(timeoutSeconds)
      };

      await Assert.That(() => options.Validate()).Throws<ArgumentException>();
   }

   [Test]
   public async Task ValidDefaultOptionsPassAndBuildDeterministicReleaseTopic()
   {
      var options = new MqttLeaseOptions();
      options.Validate();

      var res = LeaseResource.Entity("order", "42");
      var t1 = MqttLeaseWireProtocol.BuildReleaseTopic(options.ReleaseTopicPrefix, res);
      var t2 = MqttLeaseWireProtocol.BuildReleaseTopic(options.ReleaseTopicPrefix, res);

      await Assert.That(t1).IsEqualTo(t2);
      await Assert.That(t1.StartsWith(options.ReleaseTopicPrefix, StringComparison.Ordinal)).IsTrue();
      await Assert.That(t1.Length).IsEqualTo(options.ReleaseTopicPrefix.Length + 16);
   }

   [Test]
   public async Task AllReplyCodecsRoundTripAndRejectEveryTruncatedPrefix()
   {
      var res = LeaseResource.Entity("order", "mqtt-1");
      var now = new DateTimeOffset(2026, 8, 1, 0, 0, 0, TimeSpan.Zero);
      var grant = new LeaseGrant(res, LeaseMode.Exclusive, "o1", "l1", new FencingToken(5UL), now, now.AddSeconds(30), 1, 1);
      var snap = new LeaseSnapshot(res, LeaseMode.Read, "o1", "l1", new FencingToken(6UL), now, now.AddSeconds(30), 2, "meta");

      var grantBytes = MqttLeaseWireProtocol.EncodeGrantReply(grant);
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(grantBytes).Success).IsEqualTo(grant);

      for (var cut = 0; cut < grantBytes.Length; cut++)
      {
         await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(grantBytes.AsSpan(0, cut)).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      var longBytes = MqttLeaseWireProtocol.EncodeLongReply(987654321L);
      await Assert.That(MqttLeaseWireProtocol.DecodeLongReply(longBytes).Success).IsEqualTo(987654321L);

      for (var cut = 0; cut < longBytes.Length; cut++)
      {
         await Assert.That(MqttLeaseWireProtocol.DecodeLongReply(longBytes.AsSpan(0, cut)).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      var okBytes = MqttLeaseWireProtocol.EncodeOkReply();
      await Assert.That(MqttLeaseWireProtocol.DecodeVoidReply(okBytes).IsSuccess).IsTrue();
      await Assert.That(MqttLeaseWireProtocol.DecodeVoidReply([]).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var snapsBytes = MqttLeaseWireProtocol.EncodeSnapshotsReply([snap]);
      var decodedSnaps = MqttLeaseWireProtocol.DecodeSnapshotsReply(snapsBytes);
      await Assert.That(decodedSnaps.Success!.Count).IsEqualTo(1);
      await Assert.That(decodedSnaps.Success[0]).IsEqualTo(snap);

      for (var cut = 0; cut < snapsBytes.Length; cut++)
      {
         await Assert.That(MqttLeaseWireProtocol.DecodeSnapshotsReply(snapsBytes.AsSpan(0, cut)).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      var resBytes = MqttLeaseWireProtocol.EncodeResourcesReply([res, LeaseResource.Global("g")]);
      var decodedRes = MqttLeaseWireProtocol.DecodeResourcesReply(resBytes);
      await Assert.That(decodedRes.Success!.Count).IsEqualTo(2);

      for (var cut = 0; cut < resBytes.Length; cut++)
      {
         await Assert.That(MqttLeaseWireProtocol.DecodeResourcesReply(resBytes.AsSpan(0, cut)).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      }

      var errBytes = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.UpgradeBlocked(res));
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);
      await Assert.That(MqttLeaseWireProtocol.DecodeLongReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);
      await Assert.That(MqttLeaseWireProtocol.DecodeVoidReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);
      await Assert.That(MqttLeaseWireProtocol.DecodeSnapshotsReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);
      await Assert.That(MqttLeaseWireProtocol.DecodeResourcesReply(errBytes).Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);
   }

   [Test]
   [Arguments(-1)]
   [Arguments(int.MinValue)]
   [Arguments(50000)]
   [Arguments(int.MaxValue)]
   public async Task SnapshotsAndResourcesDecodersRejectHostileCounts(int hostileCount)
   {
      var payload = new byte[5];
      payload[0] = 1;
      BitConverter.TryWriteBytes(payload.AsSpan(1, 4), hostileCount);

      await Assert.That(MqttLeaseWireProtocol.DecodeSnapshotsReply(payload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(MqttLeaseWireProtocol.DecodeResourcesReply(payload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   [Arguments((byte)0)]
   [Arguments((byte)4)]
   [Arguments((byte)255)]
   public async Task GrantAndSnapshotDecodersRejectInvalidModeBytes(byte badMode)
   {
      var res = LeaseResource.Global("m");
      var now = DateTimeOffset.UtcNow;
      var grantPayload = MqttLeaseWireProtocol.EncodeGrantReply(new LeaseGrant(res, LeaseMode.Exclusive, "o", "l", new FencingToken(1UL), now, now.AddSeconds(5), 1, 1));
      var modeOffset = 1 + 1 + 4 + "global".Length + 4 + "m".Length;
      grantPayload[modeOffset] = badMode;

      var snapPayload = MqttLeaseWireProtocol.EncodeSnapshotsReply([new LeaseSnapshot(res, LeaseMode.Read, "o", "l", new FencingToken(1UL), now, now.AddSeconds(5), 1, null)]);
      var snapModeOffset = 1 + 4 + 1 + 4 + "global".Length + 4 + "m".Length;
      snapPayload[snapModeOffset] = badMode;

      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(grantPayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(MqttLeaseWireProtocol.DecodeSnapshotsReply(snapPayload).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }
}
