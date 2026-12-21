using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Server;
using Beskar.Networking.Transports.Memory;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Mqtt.Tests;

public sealed class PreReleaseMqttBugRegressionTests
{
   [Test]
   public async Task DisconnectedMqttNotificationBusRetriesSubscriptionAfterConnectAndWakesWaiters()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-retry-sub-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var subClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var pubClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var subBus = new MqttLeaseNotificationBus(subClient);
         await using var pubBus = new MqttLeaseNotificationBus(pubClient);

         var res = LeaseResource.Global("mqtt-delayed-connect");
         var offlineWait = await subBus.WaitForReleaseAsync(res, TimeSpan.FromMilliseconds(20));
         await Assert.That(offlineWait).IsFalse();

         await subClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("sub-late").Build());
         await pubClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("pub-late").Build());

         var waitTask = subBus.WaitForReleaseAsync(res, TimeSpan.FromSeconds(3)).AsTask();
         await WaitUntilWaiterRegisteredAsync(subBus);
         await pubBus.PublishReleasedAsync(res);

         var woke = await waitTask;
         await Assert.That(woke).IsTrue();

         await pubClient.DisconnectAsync(new DisconnectOptions());
         await subClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }

   [Test]
   public async Task DisconnectedMqttCoordinatorStartFailsAndRecoversAfterConnect()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-coord-retry-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var coordClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var callerClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var coordinator = new MqttLeaseCoordinator(coordClient);

         await Assert.That(async () => await coordinator.StartAsync()).Throws<InvalidOperationException>();

         await coordClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("coord-late").Build());
         await callerClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("caller-late").Build());

         await coordinator.StartAsync();

         await using var remoteStore = new MqttLeaseStore(callerClient);
         var res = LeaseResource.Global("mqtt-coord-after-retry");
         var granted = await remoteStore.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "n1", "l1", TimeSpan.FromSeconds(10)));

         await Assert.That(granted.IsSuccess).IsTrue();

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
   public async Task MqttNotificationBusResubscribesAfterDisconnectAndReconnect()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-resub-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var subClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var pubClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var subBus = new MqttLeaseNotificationBus(subClient);
         await using var pubBus = new MqttLeaseNotificationBus(pubClient);

         await subClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("sub-recon").Build());
         await pubClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("pub-recon").Build());
         await subBus.StartAsync();

         await subClient.DisconnectAsync(new DisconnectOptions());
         await subClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("sub-recon").Build());

         var res = LeaseResource.Global("mqtt-after-reconnect");
         var waitTask = subBus.WaitForReleaseAsync(res, TimeSpan.FromSeconds(3)).AsTask();
         await WaitUntilWaiterRegisteredAsync(subBus);
         await pubBus.PublishReleasedAsync(res);

         var woke = await waitTask;
         await Assert.That(woke).IsTrue();

         await pubClient.DisconnectAsync(new DisconnectOptions());
         await subClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }

   private static async Task WaitUntilWaiterRegisteredAsync(MqttLeaseNotificationBus bus)
   {
      var deadline = Environment.TickCount64 + 2_000;

      while (bus.PendingWaiterCount < 1 && Environment.TickCount64 < deadline)
      {
         await Task.Delay(5);
      }

      await Assert.That(bus.PendingWaiterCount).IsGreaterThanOrEqualTo(1);
   }
}
