# MQTT v5.0 Adapter (`Beskar.Leases.Mqtt`)

`Beskar.Leases.Mqtt` integrates with `Beskar.Mqtt` v5.0 in two composable modes: a standalone/embeddable MQTT lease coordinator with binary request-reply RPC, or a lightweight zero-polling release notification bus layered over any database store.

## Mode 1: MQTT v5.0 Coordinator + Remote Store

Host `MqttLeaseCoordinator` on a coordinator node (or embedded alongside your broker) and connect workers via `MqttLeaseStore`:

```csharp
using Beskar.Leases.Execution;
using Beskar.Leases.Mqtt;

// Coordinator node
await using var coordinator = new MqttLeaseCoordinator(coordinatorMqttClient);
await coordinator.StartAsync();

// Worker nodes
await using var store = new MqttLeaseStore(workerMqttClient, new MqttLeaseOptions
{
   CommandTopic = "beskar/leases/cmd",
   ReleaseTopicPrefix = "beskar/leases/released/",
   ReplyTopicPrefix = "beskar/leases/reply/",
   RequestTimeout = TimeSpan.FromSeconds(5)
});
await store.StartAsync();

await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId("edge-worker-01")
   .UseStore(store)
   .Build();
```

Or wire via `UseMqttCoordinatorStore(mqttClient, configure)` on `LeaseBuilder` (call `StartAsync()` on the store before high-volume waits if you need push wakeups immediately).

## Mode 2: Zero-Polling Wakeup Bus Over Any Database Store

Layer `MqttLeaseNotificationBus` over SQLite, PostgreSQL, or SQL Server so contended workers wake up within milliseconds of a release instead of waiting for the next database poll interval:

```csharp
await using var bus = new MqttLeaseNotificationBus(mqttClient);
await bus.StartAsync();

await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId("api-node-01")
   .UseSqliteFile("shared-leases.db")
   .UseNotificationBus(bus)
   .Build();
```

## Validation & Safety

- `MqttLeaseOptions` strictly rejects empty topics, wildcard characters (`#`, `+`), null characters, and non-positive timeouts.
- `MqttLeaseNotificationBus` serializes startup with a `SemaphoreSlim` gate and tracks per-resource waiters using ref-counted entries so cancelled/timed-out waits never leak memory.
- `MqttLeaseStore` validates every request locally with `LeaseValidation` before publishing an RPC frame.
