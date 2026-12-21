using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Server;
using Beskar.Networking.Transports.Memory;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Mqtt.Tests;

public sealed class MqttWireFuzzAndCoordinatorMatrixTests
{
   [Test]
   [MatrixDataSource]
   public async Task ReleaseTopicsAreUniqueAndDeterministicAcrossResourceKindsAndPrefixes(
      [Matrix(LeaseResourceKind.Global, LeaseResourceKind.Entity, LeaseResourceKind.Table, LeaseResourceKind.TableRow, LeaseResourceKind.Partition, LeaseResourceKind.Tenant, LeaseResourceKind.Custom)] LeaseResourceKind kind,
      [Matrix("beskar/leases/released/", "env/prod/rel/", "locks/")] string prefix)
   {
      var r1 = new LeaseResource(kind, "scope-a", "key-1");
      var r2 = new LeaseResource(kind, "scope-a", "key-2");

      var t1a = MqttLeaseWireProtocol.BuildReleaseTopic(prefix, r1);
      var t1b = MqttLeaseWireProtocol.BuildReleaseTopic(prefix, r1);
      var t2 = MqttLeaseWireProtocol.BuildReleaseTopic(prefix, r2);

      await Assert.That(t1a).IsEqualTo(t1b);
      await Assert.That(t1a).IsNotEqualTo(t2);
      await Assert.That(t1a.StartsWith(prefix, StringComparison.Ordinal)).IsTrue();
      await Assert.That(t1a.Length).IsEqualTo(prefix.Length + 16);
   }

   [Test]
   [MatrixDataSource]
   public async Task RequestEncodersProduceExpectedOpcodePrefixByte(
      [Matrix(MqttLeaseWireProtocol.OpAcquire, MqttLeaseWireProtocol.OpRenew, MqttLeaseWireProtocol.OpRelease, MqttLeaseWireProtocol.OpForceRevoke, MqttLeaseWireProtocol.OpInspect, MqttLeaseWireProtocol.OpListActive, MqttLeaseWireProtocol.OpPurgeExpired, MqttLeaseWireProtocol.OpUpgrade, MqttLeaseWireProtocol.OpDowngrade, MqttLeaseWireProtocol.OpRevokeByOwner, MqttLeaseWireProtocol.OpListByOwner)] byte opcode)
   {
      var res = LeaseResource.Entity("item", "42");
      var payload = opcode switch
      {
         MqttLeaseWireProtocol.OpAcquire => MqttLeaseWireProtocol.EncodeAcquireRequest(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "o", "l", TimeSpan.FromSeconds(10))),
         MqttLeaseWireProtocol.OpRenew => MqttLeaseWireProtocol.EncodeRenewRequest(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10)),
         MqttLeaseWireProtocol.OpRelease => MqttLeaseWireProtocol.EncodeReleaseRequest(res, "l", new FencingToken(1UL)),
         MqttLeaseWireProtocol.OpForceRevoke => MqttLeaseWireProtocol.EncodeForceRevokeRequest(res, "l"),
         MqttLeaseWireProtocol.OpInspect => MqttLeaseWireProtocol.EncodeInspectRequest(res),
         MqttLeaseWireProtocol.OpListActive => MqttLeaseWireProtocol.EncodeListActiveRequest(LeaseResourceKind.Entity, "item"),
         MqttLeaseWireProtocol.OpPurgeExpired => MqttLeaseWireProtocol.EncodePurgeRequest(),
         MqttLeaseWireProtocol.OpUpgrade => MqttLeaseWireProtocol.EncodeUpgradeRequest(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10)),
         MqttLeaseWireProtocol.OpDowngrade => MqttLeaseWireProtocol.EncodeDowngradeRequest(res, "l", new FencingToken(1UL), TimeSpan.FromSeconds(10)),
         MqttLeaseWireProtocol.OpRevokeByOwner => MqttLeaseWireProtocol.EncodeRevokeByOwnerRequest("o"),
         MqttLeaseWireProtocol.OpListByOwner => MqttLeaseWireProtocol.EncodeListByOwnerRequest("o"),
         _ => throw new InvalidOperationException()
      };

      await Assert.That(payload.Length).IsGreaterThanOrEqualTo(1);
      await Assert.That(payload[0]).IsEqualTo(opcode);
   }

   [Test]
   [Arguments("", "rel/", "rep/", 5)]
   [Arguments("cmd/#", "rel/", "rep/", 5)]
   [Arguments("cmd", "rel/+/", "rep/", 5)]
   [Arguments("cmd", "rel/", "rep/#/", 5)]
   [Arguments("cmd", "rel/", "rep/", 0)]
   [Arguments("cmd", "rel/", "rep/", -1)]
   public async Task BuilderExtensionsRejectInvalidOptionsEagerly(
      string cmd,
      string rel,
      string rep,
      int timeoutSeconds)
   {
      var memOptions = new MemoryTransportOptions();
      await using var client = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

      await Assert.That(() => LeaseManager.CreateBuilder().UseMqttCoordinatorStore(client, o =>
      {
         o.CommandTopic = cmd;
         o.ReleaseTopicPrefix = rel;
         o.ReplyTopicPrefix = rep;
         o.RequestTimeout = TimeSpan.FromSeconds(timeoutSeconds);
      })).Throws<ArgumentException>();

      await Assert.That(() => LeaseManager.CreateBuilder().UseMqttWakeups(client, o =>
      {
         o.CommandTopic = cmd;
         o.ReleaseTopicPrefix = rel;
         o.ReplyTopicPrefix = rep;
         o.RequestTimeout = TimeSpan.FromSeconds(timeoutSeconds);
      })).Throws<ArgumentException>();
   }

   [Test]
   public async Task MqttCoordinatorSurvivesTruncatedAndCorruptedRequestsAcrossAllElevenOpcodesAndHandlesParallelWorkers()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-fuzz-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var coordClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var fuzzerClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

         await coordClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("fuzz-coord").Build());
         await fuzzerClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("fuzzer").Build());

         await using var coordinator = new MqttLeaseCoordinator(coordClient);
         await coordinator.StartAsync();

         byte[] opcodes = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 255];

         for (var i = 0; i < opcodes.Length; i++)
         {
            await fuzzerClient.PublishAsync(PublishOptions.Create()
               .WithTopic("beskar/leases/cmd")
               .WithPayload(new[] { opcodes[i] })
               .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
               .Build());
         }

         await fuzzerClient.PublishAsync(PublishOptions.Create()
            .WithTopic("beskar/leases/cmd")
            .WithPayload(ReadOnlyMemory<byte>.Empty)
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build());

         var res = LeaseResource.Global("mqtt-parallel");
         var guard = new FencingGuard();
         var active = 0;
         var maxActive = 0;
         var violations = 0;
         var workerTasks = new Task[4];

         for (var w = 0; w < workerTasks.Length; w++)
         {
            var idx = w;
            workerTasks[w] = Task.Run(async () =>
            {
               await using var c = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
               await c.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId($"mqtt-w-{idx.ToString(CultureInfo.InvariantCulture)}").Build());
               await using var store = new MqttLeaseStore(c);
               await store.StartAsync();
               await using var mgr = LeaseManager.CreateBuilder().WithOwnerId($"w-{idx.ToString(CultureInfo.InvariantCulture)}").UseStore(store).WithAutoRenew(false).Build();

               for (var i = 0; i < 4; i++)
               {
                  await using var lease = (await mgr.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(10)))).Success!;
                  var now = Interlocked.Increment(ref active);

                  if (now > maxActive)
                  {
                     Interlocked.Exchange(ref maxActive, now);
                  }

                  if (!guard.TryAdvanceStrict(res, lease.FencingToken))
                  {
                     Interlocked.Increment(ref violations);
                  }

                  Interlocked.Decrement(ref active);
               }

               await c.DisconnectAsync(new DisconnectOptions());
            });
         }

         await Task.WhenAll(workerTasks);

         await Assert.That(maxActive).IsEqualTo(1);
         await Assert.That(violations).IsEqualTo(0);
         await Assert.That(coordinator.ActiveHolderCount).IsEqualTo(0);

         await fuzzerClient.DisconnectAsync(new DisconnectOptions());
         await coordClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }

   [Test]
   [MatrixDataSource]
   public async Task ErrorReplyCodesRoundTripAcrossAllErrorKinds(
      [Matrix(LeaseErrorCode.InvalidResource, LeaseErrorCode.InvalidOwner, LeaseErrorCode.InvalidOptions, LeaseErrorCode.AlreadyHeld, LeaseErrorCode.Timeout, LeaseErrorCode.LeaseLost, LeaseErrorCode.NotLeader, LeaseErrorCode.StoreUnavailable, LeaseErrorCode.CorruptedData, LeaseErrorCode.StoreDisposed, LeaseErrorCode.UpgradeBlocked, LeaseErrorCode.InvalidModeTransition)] LeaseErrorCode code)
   {
      var bytes = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.Create(code, $"err-{code.ToFastString()}"));

      await Assert.That(MqttLeaseWireProtocol.DecodeVoidReply(bytes).Error.Code).IsEqualTo(code);
      await Assert.That(MqttLeaseWireProtocol.DecodeLongReply(bytes).Error.Code).IsEqualTo(code);
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(bytes).Error.Code).IsEqualTo(code);
      await Assert.That(MqttLeaseWireProtocol.DecodeSnapshotsReply(bytes).Error.Code).IsEqualTo(code);
      await Assert.That(MqttLeaseWireProtocol.DecodeResourcesReply(bytes).Error.Code).IsEqualTo(code);
   }
}
