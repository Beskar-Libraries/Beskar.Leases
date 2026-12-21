using System.Diagnostics;
using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Mqtt;
using Beskar.Leases.Sqlite;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Server;
using Beskar.Networking.Transports.Memory;

Console.WriteLine("=== Beskar.Leases MQTT v5.0 Coordinator & Push Wakeup Bus Example ===");
Console.WriteLine();

var memOptions = new MemoryTransportOptions();
var endpoint = new MemoryEndPoint($"beskar-leases-mqtt-ex-{Guid.NewGuid():N}");

var broker = MqttServerFactory.CreateBuilder()
   .WithDefaultClientIdGenerator()
   .Use(new MemoryNetworkListener(endpoint, memOptions))
   .Build();

await broker.StartAsync();

var tempDir = Path.Combine(Path.GetTempPath(), $"beskar-leases-mqtt-bus-{Guid.NewGuid():N}");
Directory.CreateDirectory(tempDir);
var dbPath = Path.Combine(tempDir, "shared-leases.db");

try
{
   await using var coordClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
   await using var clientA = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
   await using var clientB = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));

   await coordClient.ConnectAsync(new ConnectOptionsBuilder(endpoint).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("lease-coordinator").Build());
   await clientA.ConnectAsync(new ConnectOptionsBuilder(endpoint).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("worker-alpha").Build());
   await clientB.ConnectAsync(new ConnectOptionsBuilder(endpoint).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("worker-beta").Build());

   Console.WriteLine("[1] Starting MqttLeaseCoordinator + remote MQTT v5 request-reply stores...");

   await using var coordinator = new MqttLeaseCoordinator(coordClient);
   await coordinator.StartAsync();

   await using var storeA = new MqttLeaseStore(clientA);
   await using var storeB = new MqttLeaseStore(clientB);
   await storeA.StartAsync();
   await storeB.StartAsync();

   await using var workerA = LeaseManager.CreateBuilder()
      .WithOwnerId("worker-alpha")
      .UseStore(storeA)
      .WithAutoRenew(false)
      .Build();

   await using var workerB = LeaseManager.CreateBuilder()
      .WithOwnerId("worker-beta")
      .UseStore(storeB)
      .WithAutoRenew(false)
      .Build();

   var job = LeaseResource.Entity("job", "video-transcode-77");
   var leaseA = (await workerA.AcquireAsync(job)).Success!;

   var waiterB = workerB.AcquireAsync(job, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5))).AsTask();
   await Task.Delay(25);

   var sw = Stopwatch.StartNew();
   await leaseA.DisposeAsync();
   await using var leaseB = (await waiterB).Success!;
   sw.Stop();

   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    Zero-polling MQTT push wakeup: worker-beta acquired {job} in {sw.Elapsed.TotalMilliseconds:F2} ms (fence #{leaseA.FencingToken.Value} -> #{leaseB.FencingToken.Value})"));

   var table = LeaseResource.Table("public", "reports");
   await using (var reader = (await workerA.AcquireAsync(table, LeaseMode.Read)).Success!)
   {
      var upgraded = await reader.UpgradeToWriteAsync();
      var downgraded = await reader.DowngradeToReadAsync();
      Console.WriteLine(string.Create(
         CultureInfo.InvariantCulture,
         $"    Remote MQTT RW transitions: Read -> Exclusive (#{upgraded.Success.Value}) -> Read (#{downgraded.Success.Value})"));
   }

   Console.WriteLine();
   Console.WriteLine("[2] Pairing MqttLeaseNotificationBus with a shared SQLite database store...");

   var busOptions = new MqttLeaseOptions { ReleaseTopicPrefix = "beskar/leases/db-released/" };
   await using var busA = new MqttLeaseNotificationBus(clientA, busOptions);
   await using var busB = new MqttLeaseNotificationBus(clientB, busOptions);
   await busA.StartAsync();
   await busB.StartAsync();

   await using var dbNodeA = LeaseManager.CreateBuilder()
      .WithOwnerId("db-node-a")
      .UseSqliteFile(dbPath)
      .UseNotificationBus(busA)
      .WithPolling(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5))
      .WithAutoRenew(false)
      .Build();

   await using var dbNodeB = LeaseManager.CreateBuilder()
      .WithOwnerId("db-node-b")
      .UseSqliteFile(dbPath)
      .UseNotificationBus(busB)
      .WithPolling(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5))
      .WithAutoRenew(false)
      .Build();

   var dbRes = LeaseResource.Global("shared-db-work");
   var dbLeaseA = (await dbNodeA.AcquireAsync(dbRes)).Success!;

   var dbWaitB = dbNodeB.AcquireAsync(dbRes, options: new LeaseAcquireOptions(AcquireTimeout: TimeSpan.FromSeconds(5))).AsTask();
   await Task.Delay(25);

   var swDb = Stopwatch.StartNew();
   await dbLeaseA.DisposeAsync();
   await using var dbLeaseB = (await dbWaitB).Success!;
   swDb.Stop();

   Console.WriteLine(string.Create(
      CultureInfo.InvariantCulture,
      $"    DB polling was 5000 ms, yet MQTT wakeup bus delivered SQLite handoff in {swDb.Elapsed.TotalMilliseconds:F2} ms (fence #{dbLeaseB.FencingToken.Value})!"));

   await clientB.DisconnectAsync(new DisconnectOptions());
   await clientA.DisconnectAsync(new DisconnectOptions());
   await coordClient.DisconnectAsync(new DisconnectOptions());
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
      // ignored
   }
}
