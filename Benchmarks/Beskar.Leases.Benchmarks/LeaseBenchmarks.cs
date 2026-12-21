using BenchmarkDotNet.Attributes;
using Beskar.Leases.Audit;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;
using Beskar.Leases.Mqtt;
using Beskar.Leases.Sqlite;
using Beskar.Leases.Storage;
using Beskar.Mqtt.Client;
using Beskar.Mqtt.Common.Builders.Connecting;
using Beskar.Mqtt.Common.Builders.Disconnecting;
using Beskar.Mqtt.Common.Interfaces;
using Beskar.Mqtt.Protocol.Enums;
using Beskar.Mqtt.Server;
using Beskar.Networking.Transports.Memory;

namespace Beskar.Leases.Benchmarks;

[MemoryDiagnoser]
[SimpleJob(launchCount: 1, warmupCount: 3, iterationCount: 8)]
public class LeaseBenchmarks
{
   private InMemoryLeaseStore _inMemoryStore = null!;
   private LeaseManager _inMemoryManager = null!;
   private SqliteLeaseStore _sqliteStore = null!;
   private FencingGuard _fencingGuard = null!;
   private AuditLeaseObserver _auditObserver = null!;
   private MqttServer _mqttBroker = null!;
   private IMqttClient _coordClient = null!;
   private IMqttClient _nodeClient = null!;
   private MqttLeaseCoordinator _mqttCoordinator = null!;
   private MqttLeaseStore _mqttStore = null!;

   private LeaseAcquireRequest _exclusiveRequest;
   private LeaseAcquireRequest _readRequest;
   private LeaseAcquireRequest _semaphoreRequest;
   private LeaseResource _fenceResource;
   private FencingToken _fenceToken;
   private LeaseEvent _filteredRenewEvent;
   private LeaseEvent _auditedAcquireEvent;

   [GlobalSetup]
   public void Setup()
   {
      _inMemoryStore = new InMemoryLeaseStore();
      _inMemoryManager = LeaseManager.CreateBuilder()
         .WithOwnerId("bench-node")
         .UseStore(_inMemoryStore)
         .WithAutoRenew(false)
         .Build();

      _sqliteStore = new SqliteLeaseStore(SqliteLeaseStoreOptions.ForInMemory());

      _fencingGuard = new FencingGuard();
      _fenceResource = BenchLeases.Order("ord-1").Resource;
      _fenceToken = new FencingToken(42UL);
      _fencingGuard.TryAccept(_fenceResource, _fenceToken);

      _auditObserver = new AuditLeaseObserver(new NoOpAuditRecorder());
      _filteredRenewEvent = new LeaseEvent(
         LeaseEventKind.Renewed,
         BenchLeases.GlobalSync.Resource,
         LeaseMode.Exclusive,
         "bench-node",
         _fenceToken,
         DateTimeOffset.UtcNow,
         TimeSpan.Zero);

      _auditedAcquireEvent = new LeaseEvent(
         LeaseEventKind.Acquired,
         BenchLeases.GlobalSync.Resource,
         LeaseMode.Exclusive,
         "bench-node",
         _fenceToken,
         DateTimeOffset.UtcNow,
         TimeSpan.Zero);

      _exclusiveRequest = new LeaseAcquireRequest(BenchLeases.GlobalSync.Resource, LeaseMode.Exclusive, "bench-node", "l-ex", TimeSpan.FromSeconds(30));
      _readRequest = new LeaseAcquireRequest(BenchLeases.OrdersTable.Resource, LeaseMode.Read, "bench-node", "l-rd", TimeSpan.FromSeconds(30));
      _semaphoreRequest = new LeaseAcquireRequest(BenchLeases.Workers.Resource, LeaseMode.Semaphore, "bench-node", "l-sem", TimeSpan.FromSeconds(30), MaxConcurrency: 8);

      var memOptions = new MemoryTransportOptions();
      var ep = new MemoryEndPoint($"bench-leases-mqtt-{Guid.NewGuid():N}");
      _mqttBroker = MqttServerFactory.CreateBuilder().WithDefaultClientIdGenerator().Use(new MemoryNetworkListener(ep, memOptions)).Build();
      _mqttBroker.StartAsync().GetAwaiter().GetResult();

      _coordClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
      _nodeClient = MqttClientFactory.Create(new MemoryNetworkClient(memOptions));
      _coordClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("bench-coord").Build()).GetAwaiter().GetResult();
      _nodeClient.ConnectAsync(new ConnectOptionsBuilder(ep).WithProtocolVersion(MqttProtocolVersion.V50).WithClientId("bench-client").Build()).GetAwaiter().GetResult();

      _mqttCoordinator = new MqttLeaseCoordinator(_coordClient);
      _mqttCoordinator.StartAsync().AsTask().GetAwaiter().GetResult();

      _mqttStore = new MqttLeaseStore(_nodeClient);
      _mqttStore.StartAsync().AsTask().GetAwaiter().GetResult();
   }

   [GlobalCleanup]
   public void Cleanup()
   {
      _auditObserver.DisposeAsync().AsTask().GetAwaiter().GetResult();
      _mqttStore.DisposeAsync().AsTask().GetAwaiter().GetResult();
      _mqttCoordinator.DisposeAsync().AsTask().GetAwaiter().GetResult();
      _nodeClient.DisconnectAsync(new DisconnectOptions()).GetAwaiter().GetResult();
      _coordClient.DisconnectAsync(new DisconnectOptions()).GetAwaiter().GetResult();
      _nodeClient.DisposeAsync().AsTask().GetAwaiter().GetResult();
      _coordClient.DisposeAsync().AsTask().GetAwaiter().GetResult();
      _mqttBroker.StopAsync().GetAwaiter().GetResult();
      _mqttBroker.DisposeAsync().AsTask().GetAwaiter().GetResult();
      _sqliteStore.DisposeAsync().AsTask().GetAwaiter().GetResult();
      _inMemoryManager.DisposeAsync().AsTask().GetAwaiter().GetResult();
      _inMemoryStore.DisposeAsync().AsTask().GetAwaiter().GetResult();
   }

   [Benchmark]
   public ulong InMemoryStoreAcquireAndRelease()
   {
      var grant = _inMemoryStore.TryAcquire(_exclusiveRequest).Success;
      _inMemoryStore.Release(grant.Resource, grant.LeaseId, grant.FencingToken);
      return grant.FencingToken.Value;
   }

   [Benchmark]
   public ulong InMemoryStoreReadAcquireAndRelease()
   {
      var grant = _inMemoryStore.TryAcquire(_readRequest).Success;
      _inMemoryStore.Release(grant.Resource, grant.LeaseId, grant.FencingToken);
      return grant.FencingToken.Value;
   }

   [Benchmark]
   public ulong InMemoryStoreSemaphoreAcquireAndRelease()
   {
      var grant = _inMemoryStore.TryAcquire(_semaphoreRequest).Success;
      _inMemoryStore.Release(grant.Resource, grant.LeaseId, grant.FencingToken);
      return grant.FencingToken.Value;
   }

   [Benchmark]
   public ulong InMemoryStoreUpgradeDowngrade()
   {
      var readGrant = _inMemoryStore.TryAcquire(_readRequest).Success;
      var writeGrant = _inMemoryStore.UpgradeAt(readGrant.Resource, readGrant.LeaseId, readGrant.FencingToken, TimeSpan.FromSeconds(30), DateTimeOffset.UtcNow.UtcTicks).Success;
      var backGrant = _inMemoryStore.DowngradeAt(writeGrant.Resource, writeGrant.LeaseId, writeGrant.FencingToken, TimeSpan.FromSeconds(30), DateTimeOffset.UtcNow.UtcTicks).Success;
      _inMemoryStore.Release(backGrant.Resource, backGrant.LeaseId, backGrant.FencingToken);
      return backGrant.FencingToken.Value;
   }

   [Benchmark]
   public bool FencingGuardHotAccept()
      => _fencingGuard.TryAccept(_fenceResource, _fenceToken);

   [Benchmark]
   public ulong GeneratedCatalogResourceHash64()
      => BenchLeases.Order("ord-999").Resource.ComputeHash64();

   [Benchmark]
   public void AuditObserverFilteredHotPath()
      => _auditObserver.OnEvent(in _filteredRenewEvent);

   [Benchmark]
   public void AuditObserverEnqueueHotPath()
      => _auditObserver.OnEvent(in _auditedAcquireEvent);

   [Benchmark]
   public ulong InMemoryManagerAcquireAndDispose()
   {
      var handle = _inMemoryManager.TryAcquireAsync(BenchLeases.GlobalSync.Resource).GetAwaiter().GetResult().Success!;
      var fence = handle.FencingToken.Value;
      handle.DisposeAsync().GetAwaiter().GetResult();
      return fence;
   }

   [Benchmark]
   public ulong InMemoryManagerReentrantAcquire()
   {
      var outer = _inMemoryManager.AcquireReentrantAsync(BenchLeases.GlobalSync.Resource).GetAwaiter().GetResult().Success!;
      var inner = _inMemoryManager.AcquireReentrantAsync(BenchLeases.GlobalSync.Resource).GetAwaiter().GetResult().Success!;
      var fence = inner.FencingToken.Value;
      inner.DisposeAsync().GetAwaiter().GetResult();
      outer.DisposeAsync().GetAwaiter().GetResult();
      return fence;
   }

   [Benchmark]
   public ulong SqliteStoreAcquireAndRelease()
   {
      var grant = _sqliteStore.TryAcquireAsync(_exclusiveRequest).AsTask().GetAwaiter().GetResult().Success;
      _sqliteStore.ReleaseAsync(grant.Resource, grant.LeaseId, grant.FencingToken).AsTask().GetAwaiter().GetResult();
      return grant.FencingToken.Value;
   }

   [Benchmark]
   public ulong MqttCoordinatorAcquireAndRelease()
   {
      var grant = _mqttStore.TryAcquireAsync(_exclusiveRequest).AsTask().GetAwaiter().GetResult().Success;
      _mqttStore.ReleaseAsync(grant.Resource, grant.LeaseId, grant.FencingToken).AsTask().GetAwaiter().GetResult();
      return grant.FencingToken.Value;
   }
}
