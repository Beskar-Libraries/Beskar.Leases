using System.Diagnostics;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Sqlite;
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

public sealed class MqttLeaseIntegrationTests
{
   [Test]
   public async Task MqttCoordinatorSupportsAllOperationsPushWakeupsAndResistsCorruptInboundFrames()
   {
      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-coord-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var coordClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var clientA = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var clientB = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

         await coordClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("coord").Build());
         await clientA.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("node-a").Build());
         await clientB.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("node-b").Build());

         await using var coordinator = new MqttLeaseCoordinator(coordClient);
         await coordinator.StartAsync();

         await using var storeA = new MqttLeaseStore(clientA);
         await using var storeB = new MqttLeaseStore(clientB);
         await storeA.StartAsync();
         await storeB.StartAsync();

         await using var mgrA = LeaseManager.CreateBuilder().WithOwnerId("a").UseStore(storeA).WithAutoRenew(false).Build();
         await using var mgrB = LeaseManager.CreateBuilder().WithOwnerId("b").UseStore(storeB).WithAutoRenew(false).Build();

         var badValidation = await storeA.TryAcquireAsync(new LeaseAcquireRequest(new LeaseResource((LeaseResourceKind)99, "s", "k"), LeaseMode.Exclusive, "a", "l", TimeSpan.FromSeconds(10)));
         await Assert.That(badValidation.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);

         var res = LeaseResource.Entity("job", "j-1");
         var leaseA = (await mgrA.AcquireAsync(res)).Success!;
         var renewedA = await leaseA.RenewAsync(TimeSpan.FromSeconds(45));
         var inspected = (await mgrB.InspectAsync(res)).Success!;

         var waitTaskB = mgrB.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5))).AsTask();
         await Task.Delay(25);
         await leaseA.DisposeAsync();
         await using var leaseB = (await waitTaskB).Success!;

         var table = LeaseResource.Table("public", "events");
         await using (var r1 = (await mgrA.AcquireTableReadAsync("public", "events")).Success!)
         {
            var r2 = (await mgrB.AcquireTableReadAsync("public", "events")).Success!;
            var blockedUpgrade = await r1.UpgradeToWriteAsync();
            await Assert.That(blockedUpgrade.Error.Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);

            await r2.DisposeAsync();
            var up = await r1.UpgradeToWriteAsync();
            var down = await r1.DowngradeToReadAsync();
            await Assert.That(up.IsSuccess).IsTrue();
            await Assert.That(down.IsSuccess).IsTrue();
            await Assert.That(down.Success).IsGreaterThan(up.Success);
         }

         _ = (await mgrA.AcquireGlobalAsync("evict-1")).Success!;
         _ = (await mgrA.AcquireGlobalAsync("evict-2")).Success!;
         var listedActive = (await mgrB.ListActiveAsync(LeaseResourceKind.Global)).Success!;
         var listedByOwner = (await mgrB.ListByOwnerAsync("a")).Success!;
         var revokedByOwner = (await mgrB.RevokeByOwnerAsync("a")).Success;
         var purged = (await mgrB.PurgeExpiredAsync()).Success;

         var corruptPublish = PublishOptions.Create()
            .WithTopic("beskar/leases/cmd")
            .WithPayload(new byte[] { 255, 1, 2 })
            .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
            .Build();
         await clientA.PublishAsync(corruptPublish);

         var stillHealthy = (await mgrB.AcquireGlobalAsync("after-corrupt")).Success!;
         var forceRevoked = (await mgrA.ForceRevokeAsync(stillHealthy.Resource)).Success;

         await Assert.That(renewedA.IsSuccess).IsTrue();
         await Assert.That(inspected.Count).IsEqualTo(1);
         await Assert.That(inspected[0].OwnerId).IsEqualTo("a");
         await Assert.That(leaseB.FencingToken).IsGreaterThan(leaseA.FencingToken);
         await Assert.That(listedActive.Count).IsEqualTo(2);
         await Assert.That(listedByOwner.Count).IsEqualTo(2);
         await Assert.That(revokedByOwner).IsEqualTo(2);
         await Assert.That(purged).IsGreaterThanOrEqualTo(0);
         await Assert.That(forceRevoked).IsEqualTo(1);
         await Assert.That(coordinator.ActiveHolderCount).IsEqualTo(1);

         await clientB.DisconnectAsync(new DisconnectOptions());
         await clientA.DisconnectAsync(new DisconnectOptions());
         await coordClient.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();
      }
   }

   [Test]
   public async Task MqttNotificationBusAcceleratesSqliteHandoffAndCleansUpCancelledWaiters()
   {
      var tempDir = Path.Combine(Path.GetTempPath(), $"beskar-mqtt-bus-test-{Guid.NewGuid():N}");
      Directory.CreateDirectory(tempDir);
      var dbPath = Path.Combine(tempDir, "shared.db");

      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"test-mqtt-bus-{Guid.NewGuid():N}");
      var broker = MqttServerFactory.CreateBuilder()
         .WithDefaultClientIdGenerator()
         .Use(new MemoryNetworkListener(ep, memOptions))
         .Build();

      await broker.StartAsync();

      try
      {
         await using var clientA = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
         await using var clientB = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

         await clientA.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("bus-a").Build());
         await clientB.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("bus-b").Build());

         await using var busA = new MqttLeaseNotificationBus(clientA);
         await using var busB = new MqttLeaseNotificationBus(clientB);
         await Task.WhenAll(busA.StartAsync().AsTask(), busA.StartAsync().AsTask(), busB.StartAsync().AsTask());

         await using var mgrA = LeaseManager.CreateBuilder()
            .WithOwnerId("a")
            .UseSqliteFile(dbPath)
            .UseNotificationBus(busA)
            .WithPolling(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5))
            .WithAutoRenew(false)
            .Build();

         await using var mgrB = LeaseManager.CreateBuilder()
            .WithOwnerId("b")
            .UseSqliteFile(dbPath)
            .UseNotificationBus(busB)
            .WithPolling(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5))
            .WithAutoRenew(false)
            .Build();

         var res = LeaseResource.Global("bus-handoff");
         var lA = (await mgrA.AcquireAsync(res)).Success!;

         var waitB = mgrB.AcquireAsync(res, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5))).AsTask();
         await Task.Delay(30);

         var sw = Stopwatch.StartNew();
         await lA.DisposeAsync();
         await using var lB = (await waitB).Success!;
         sw.Stop();

         await Assert.That(lB.FencingToken).IsGreaterThan(lA.FencingToken);
         await Assert.That(sw.ElapsedMilliseconds).IsLessThan(2_000L);

         using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(30));

         try
         {
            await busB.WaitForReleaseAsync(LeaseResource.Global("cancel-waiter"), TimeSpan.FromSeconds(5), cts.Token);
         }
         catch (OperationCanceledException)
         {
         }

         await Assert.That(busB.PendingWaiterCount).IsEqualTo(0);

         await clientB.DisconnectAsync(new DisconnectOptions());
         await clientA.DisconnectAsync(new DisconnectOptions());
      }
      finally
      {
         await broker.StopAsync();
         await broker.DisposeAsync();

         try
         {
            Directory.Delete(tempDir, recursive: true);
         }
         catch
         {
         }
      }
   }

   [Test]
   public async Task DisposedMqttStoreReturnsStoreDisposedAcrossAllMethods()
   {
      var memOptions = new MemoryTransportOptions();
      await using var client = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
      var store = new MqttLeaseStore(client);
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
}
