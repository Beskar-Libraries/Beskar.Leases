using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Storage;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Server;
using Beskar.Networking.Transports.Memory;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Mqtt.Tests;

public sealed class MqttSecurityAndReliabilityTests
{
   [Test]
   [Arguments("beskar/cmd", "beskar/rel", "beskar/rep/")]
   [Arguments("beskar/cmd", "beskar/rel/", "beskar/rep")]
   [Arguments("beskar/cmd\n", "beskar/rel/", "beskar/rep/")]
   [Arguments("beskar/cmd", "beskar/rel\r/", "beskar/rep/")]
   [Arguments("beskar/cmd", "beskar/rel/", "beskar/rep\u007f/")]
   public async Task OptionsRejectMissingTrailingSlashAndControlCharacters(
      string commandTopic,
      string releasePrefix,
      string replyPrefix)
   {
      var options = new MqttLeaseOptions
      {
         CommandTopic = commandTopic,
         ReleaseTopicPrefix = releasePrefix,
         ReplyTopicPrefix = replyPrefix
      };

      await Assert.That(() => options.Validate()).Throws<ArgumentException>();
   }

   [Test]
   public async Task WireProtocolRejectsMalformedTimestampsZeroTokensInvalidErrorCodesAndTrailingBytes()
   {
      var res = LeaseResource.Entity("order", "mqtt-sec");
      var now = new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);
      var grant = new LeaseGrant(res, LeaseMode.Exclusive, "o1", "l1", new FencingToken(9UL), now, now.AddSeconds(30), 1, 1);
      var grantBytes = MqttLeaseWireProtocol.EncodeGrantReply(grant);

      byte[] paddedGrant = [.. grantBytes, 0x01];
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(paddedGrant).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var fixedTail = grantBytes.Length - 32;

      var zeroToken = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteUInt64LittleEndian(zeroToken.AsSpan(fixedTail, 8), 0UL);
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(zeroToken).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var negativeTicks = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteInt64LittleEndian(negativeTicks.AsSpan(fixedTail + 8, 8), -1L);
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(negativeTicks).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var maxTicks = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteInt64LittleEndian(maxTicks.AsSpan(fixedTail + 16, 8), long.MaxValue);
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(maxTicks).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var zeroActive = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteInt32LittleEndian(zeroActive.AsSpan(fixedTail + 24, 4), 0);
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(zeroActive).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var zeroMaxConc = (byte[])grantBytes.Clone();
      BinaryPrimitives.WriteInt32LittleEndian(zeroMaxConc.AsSpan(fixedTail + 28, 4), 0);
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(zeroMaxConc).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var snap = new LeaseSnapshot(res, LeaseMode.Read, "o1", "l1", new FencingToken(5UL), now, now.AddSeconds(30), 2, "m");
      var snapBytes = MqttLeaseWireProtocol.EncodeSnapshotsReply([snap]);

      byte[] paddedSnap = [.. snapBytes, 0x07];
      await Assert.That(MqttLeaseWireProtocol.DecodeSnapshotsReply(paddedSnap).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var oversizedSnaps = new byte[100];
      oversizedSnaps[0] = 1;
      BinaryPrimitives.WriteInt32LittleEndian(oversizedSnaps.AsSpan(1, 4), 20);
      await Assert.That(MqttLeaseWireProtocol.DecodeSnapshotsReply(oversizedSnaps).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      byte[] paddedLong = [.. MqttLeaseWireProtocol.EncodeLongReply(55L), 0x00];
      await Assert.That(MqttLeaseWireProtocol.DecodeLongReply(paddedLong).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      byte[] paddedOk = [.. MqttLeaseWireProtocol.EncodeOkReply(), 0x00];
      await Assert.That(MqttLeaseWireProtocol.DecodeVoidReply(paddedOk).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      byte[] paddedResources = [.. MqttLeaseWireProtocol.EncodeResourcesReply([res]), 0x00];
      await Assert.That(MqttLeaseWireProtocol.DecodeResourcesReply(paddedResources).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      var badErr = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.AlreadyHeld(res));
      badErr[1] = 200;
      await Assert.That(MqttLeaseWireProtocol.DecodeGrantReply(badErr).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);

      byte[] paddedErr = [.. MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.AlreadyHeld(res)), 0x11];
      await Assert.That(MqttLeaseWireProtocol.DecodeVoidReply(paddedErr).Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   public async Task CoordinatorDropsRepliesTargetedOutsideReplyTopicPrefix()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-resp-spoof-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var coordClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var attackerClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var victimClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

         await coordClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("coord").Build());
         await attackerClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("attacker").Build());
         await victimClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("victim").Build());

         var spoofedHits = 0;
         using var victimSub = victimClient.AddMessageReceiveHandler((ctx, _) =>
         {
            Interlocked.Increment(ref spoofedHits);
            return ValueTask.CompletedTask;
         });

         await victimClient.SubscribeAsync(SubscribeOptions.Create()
            .WithTopicFilter("victim/arbitrary/topic", QualityOfServiceType.AtMostOnce)
            .WithTopicFilter("beskar/leases/released/#", QualityOfServiceType.AtMostOnce)
            .Build());

         await using var coordinator = new MqttLeaseCoordinator(coordClient);
         await coordinator.StartAsync();

         var res = LeaseResource.Global("spoof-target");
         var inspectPayload = MqttLeaseWireProtocol.EncodeInspectRequest(res);

         await attackerClient.PublishAsync(PublishOptions.Create()
            .WithTopic("beskar/leases/cmd")
            .WithPayload(inspectPayload)
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithResponseTopic("victim/arbitrary/topic")
            .Build());

         await attackerClient.PublishAsync(PublishOptions.Create()
            .WithTopic("beskar/leases/cmd")
            .WithPayload(inspectPayload)
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithResponseTopic("beskar/leases/released/forged-wakeup")
            .Build());

         await using var legitStore = new MqttLeaseStore(attackerClient);
         var legitInspect = await legitStore.InspectAsync(res);
         await Assert.That(legitInspect.IsSuccess).IsTrue();
         await Assert.That(Volatile.Read(ref spoofedHits)).IsEqualTo(0);

         await victimClient.DisconnectAsync(new DisconnectOptions());
         await attackerClient.DisconnectAsync(new DisconnectOptions());
         await coordClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }

   [Test]
   [Arguments(LeaseMode.Exclusive, 1)]
   [Arguments(LeaseMode.Read, 1)]
   [Arguments(LeaseMode.Semaphore, 2)]
   public async Task CoordinatorHandlesDuplicateAcquireDeliveryIdempotentlyAcrossModes(LeaseMode mode, int maxConcurrency)
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-idemp-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var coordClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var callerClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

         await coordClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("coord").Build());
         await callerClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("caller").Build());

         await using var coordinator = new MqttLeaseCoordinator(coordClient);
         await coordinator.StartAsync();

         var res = LeaseResource.Global($"idemp-{mode.ToFastString()}");
         var request = new LeaseAcquireRequest(res, mode, "worker-1", "fixed-lease-id-1", TimeSpan.FromMinutes(5), maxConcurrency);
         var payload = MqttLeaseWireProtocol.EncodeAcquireRequest(request);
         var replyTopic = $"beskar/leases/reply/{Guid.NewGuid():N}";

         var firstRpc = await callerClient.RequestAsync(PublishOptions.Create()
            .WithTopic("beskar/leases/cmd")
            .WithPayload(payload)
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithResponseTopic(replyTopic)
            .WithCorrelationData(Encoding.ASCII.GetBytes("req-1"))
            .Build(), TimeSpan.FromSeconds(5));

         var secondRpc = await callerClient.RequestAsync(PublishOptions.Create()
            .WithTopic("beskar/leases/cmd")
            .WithPayload(payload)
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .WithResponseTopic(replyTopic)
            .WithCorrelationData(Encoding.ASCII.GetBytes("req-2"))
            .Build(), TimeSpan.FromSeconds(5));

         await Assert.That(firstRpc.IsSuccess).IsTrue();
         await Assert.That(secondRpc.IsSuccess).IsTrue();

         var firstGrant = MqttLeaseWireProtocol.DecodeGrantReply(firstRpc.Success!.Payload.Span);
         var secondGrant = MqttLeaseWireProtocol.DecodeGrantReply(secondRpc.Success!.Payload.Span);

         await Assert.That(firstGrant.IsSuccess).IsTrue();
         await Assert.That(secondGrant.IsSuccess).IsTrue();
         await Assert.That(secondGrant.Success.FencingToken).IsEqualTo(firstGrant.Success.FencingToken);
         await Assert.That(secondGrant.Success.ActiveHolders).IsEqualTo(1);
         await Assert.That(coordinator.ActiveHolderCount).IsEqualTo(1);

         if (mode == LeaseMode.Exclusive)
         {
            var otherPayload = MqttLeaseWireProtocol.EncodeAcquireRequest(
               new LeaseAcquireRequest(res, LeaseMode.Exclusive, "worker-2", "other-lease-id", TimeSpan.FromMinutes(5)));

            var otherRpc = await callerClient.RequestAsync(PublishOptions.Create()
               .WithTopic("beskar/leases/cmd")
               .WithPayload(otherPayload)
               .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
               .WithResponseTopic(replyTopic)
               .WithCorrelationData(Encoding.ASCII.GetBytes("req-3"))
               .Build(), TimeSpan.FromSeconds(5));

            var otherResult = MqttLeaseWireProtocol.DecodeGrantReply(otherRpc.Success!.Payload.Span);
            await Assert.That(otherResult.Failed).IsTrue();
            await Assert.That(otherResult.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
         }

         await callerClient.DisconnectAsync(new DisconnectOptions());
         await coordClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }

   [Test]
   public async Task CoordinatorStartAsyncIsIdempotentAndSupportsExternalStoreWithoutOwningDisposal()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-ext-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var coordClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var callerClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

         await coordClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("coord").Build());
         await callerClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("caller").Build());

         await using var externalStore = new InMemoryLeaseStore();
         var coordinator = new MqttLeaseCoordinator(coordClient, externalStore, ownsStore: false);
         await Task.WhenAll(coordinator.StartAsync().AsTask(), coordinator.StartAsync().AsTask(), coordinator.StartAsync().AsTask());

         await using var remoteStore = new MqttLeaseStore(callerClient);
         var res = LeaseResource.Entity("doc", "ext-1");
         var granted = await remoteStore.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromMinutes(5)));

         await Assert.That(granted.IsSuccess).IsTrue();
         await Assert.That(coordinator.ActiveHolderCount).IsEqualTo(1);

         var inspectedBeforeDispose = await externalStore.InspectAsync(res);
         await Assert.That(inspectedBeforeDispose.Success!.Count).IsEqualTo(1);

         await coordinator.DisposeAsync();

         var inspectedAfterDispose = await externalStore.InspectAsync(res);
         await Assert.That(inspectedAfterDispose.IsSuccess).IsTrue();
         await Assert.That(inspectedAfterDispose.Success!.Count).IsEqualTo(1);

         await callerClient.DisconnectAsync(new DisconnectOptions());
         await coordClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }

   [Test]
   public async Task DisconnectedMqttLeaseStoreReturnsStoreUnavailableInsteadOfThrowing()
   {
      var memOptions = new MemoryTransportOptions();
      await using var disconnectedClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
      await using var store = new MqttLeaseStore(
         disconnectedClient,
         new MqttLeaseOptions { RequestTimeout = TimeSpan.FromMilliseconds(200) });

      var result = await store.TryAcquireAsync(
         new LeaseAcquireRequest(LeaseResource.Global("offline"), LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromSeconds(10)));

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.StoreUnavailable);
   }

   [Test]
   public async Task NotificationBusHandlesConcurrentWaiterChurnAndDisposeSafely()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-churn-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var pubClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var subClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

         await pubClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("pub").Build());
         await subClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("sub").Build());

         await using var pubBus = new MqttLeaseNotificationBus(pubClient);
         var subBus = new MqttLeaseNotificationBus(subClient);
         await subBus.StartAsync();

         var res = LeaseResource.Global("churn-lock");
         var tasks = new List<Task>();

         for (var i = 0; i < 20; i++)
         {
            var idx = i;
            tasks.Add(Task.Run(async () =>
            {
               if (idx % 2 == 0)
               {
                  using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(25));

                  try
                  {
                     await subBus.WaitForReleaseAsync(res, TimeSpan.FromSeconds(2), cts.Token);
                  }
                  catch (OperationCanceledException)
                  {
                  }
               }
               else
               {
                  await subBus.WaitForReleaseAsync(res, TimeSpan.FromMilliseconds(40));
               }
            }));

            if (idx % 4 == 0)
            {
               tasks.Add(pubBus.PublishReleasedAsync(res).AsTask());
            }
         }

         await Task.WhenAll(tasks);
         await Assert.That(subBus.PendingWaiterCount).IsEqualTo(0);

         var blockedWaiter = subBus.WaitForReleaseAsync(LeaseResource.Global($"dispose-{Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture)}"), TimeSpan.FromSeconds(10)).AsTask();
         await Task.Delay(20);
         await subBus.DisposeAsync();

         var wokeOnDispose = await blockedWaiter;
         await Assert.That(wokeOnDispose).IsFalse();
         await Assert.That(subBus.PendingWaiterCount).IsEqualTo(0);

         await subClient.DisconnectAsync(new DisconnectOptions());
         await pubClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }
}
