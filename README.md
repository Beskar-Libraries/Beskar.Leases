<p align="center">
   <img src="https://raw.githubusercontent.com/Beskar-Libraries/Beskar.Leases/main/Resources/banner.png" alt="Beskar.Leases" width="100%" />
</p>
<p align="center">
   Fast, <code>.NET 11</code> native, zero-allocation distributed locking, fencing-token leases, leader election, and concurrency coordination engine.<br/>
   Scales seamlessly from a single-binary CPU-sharded RAM store or SQLite WAL file to PostgreSQL (1-RTT CTEs, advisory locks &amp; <code>LISTEN</code>/<code>NOTIFY</code>), SQL Server (fail-closed <code>sp_getapplock</code>), <code>Beskar.Networking.Raft</code> consensus, and <code>Beskar.Mqtt</code> v5.0 push-wakeup coordination, with compile-time source-generated catalogs and tamper-evident <code>Beskar.Audit</code> trails.<br/>
   NativeAOT-compatible core built on <code>Beskar.Memory</code>.<br/><br/>
   <a href="#about">About</a>
   ·
   <a href="#nuget-packages-overview">NuGet Packages</a>
   ·
   <a href="#quick-start">Quick Start</a>
   ·
   <a href="#roslyn-source-generator">Source Generator</a>
   ·
   <a href="#stores--adapters-comparison">Stores &amp; Adapters</a>
   ·
   <a href="#enterprise-safety-guarantees">Safety Guarantees</a>
   ·
   <a href="#examples">Examples</a>
   ·
   <a href="#documentation">Documentation</a>
   ·
   <a href="#performance-benchmarks">Performance</a>
</p>
<br/>

---
<br/>

![.NET 11](https://img.shields.io/badge/.NET-11.0-blueviolet)
![Code Poetry](https://img.shields.io/badge/code-is_poetry-orange)
![Issues](https://img.shields.io/github/issues/Beskar-Libraries/Beskar.Leases)
![Repo Size](https://img.shields.io/github/repo-size/Beskar-Libraries/Beskar.Leases.svg)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](https://raw.githubusercontent.com/Beskar-Libraries/Beskar.Leases/main/LICENSE.md)

## About

- Built for **.NET 11**, NativeAOT-ready across core and 5 of 6 adapters, and reflection-free on hot paths.
- **Fast**: `128.4 ns` (`0 B`) reader locks, `133.8 ns` (`0 B`) counting semaphores, `134.1 ns` (`0 B`) exclusive locks, `298.1 ns` (`0 B`) atomic Read -> Exclusive -> Read transitions, `12.4 ns` (`0 B`) `FencingGuard` validation, and `37.9 us` live MQTT v5.0 cluster coordinator RPC roundtrips.
- **Split-brain resistant by design**: Every lease grant carries a strictly monotonic 64-bit `FencingToken`; `FencingGuard` rejects stale writes from paused or partitioned zombie nodes in `12.4 ns` (`0 B`), while `ILeaseHandle.LostToken` cancels before hard TTL expiry via a configurable safety margin.
- **Full enterprise lock primitives**: Exclusive locks, writer-fair Reader-Writer locks with atomic `UpgradeToWriteAsync` and `DowngradeToReadAsync`, distributed counting semaphores, re-entrant async execution flows (`AllowReentry`), deadlock-free canonically sorted multi-locks (`AcquireAllAsync`), `DistributedBarrier`, `LeaderElectionRunner`, and bulk crash eviction (`RevokeByOwnerAsync`).
- **One-line backend swaps**: Swap between `InMemoryLeaseStore`, `SqliteLeaseStore`, `PostgreSqlLeaseStore` / `PostgresAdvisoryLeaseStore`, `SqlServerLeaseStore` / `SqlServerAppLockLeaseStore`, `RaftLeaseStore`, and `MqttLeaseStore` without changing a single line of business logic.
- **Zero-polling release wakeups**: Attach `PostgresListenNotifyBus` or `MqttLeaseNotificationBus` on top of any database store to turn multi-second polling into millisecond handoffs.
- **Auditable & observable**: Built-in OpenTelemetry `Meter("Beskar.Leases")` metrics and optional `Beskar.Leases.Audit` observer streaming revocations, mode transitions, and leadership failovers into tamper-evident `Beskar.Audit` SHA-256 hash chains.

---

## NuGet Packages Overview

| Package / Project | Description | NuGet Link |
| :--- | :--- | :--- |
| **Beskar.Leases** | Core `LeaseManager`, CPU-sharded `InMemoryLeaseStore`, `FencingGuard`, `LeaderElectionRunner`, `DistributedBarrier`, `LeaseBuilder`, DI extensions, OpenTelemetry metrics, and bundled Roslyn source generator. | [![NuGet Version](https://img.shields.io/nuget/v/Beskar.Leases.svg)](https://www.nuget.org/packages/Beskar.Leases/) |
| **Beskar.Leases.Contracts** | Lightweight zero-reflection contracts: `LeaseResource`, `FencingToken`, `LeaseDescriptor`, `LeaseError`, `LeaseValidation`, `LeaseBinaryCodec`, `[LeaseCatalog]` attributes, enums, models, and interfaces. | [![NuGet Version](https://img.shields.io/nuget/v/Beskar.Leases.Contracts.svg)](https://www.nuget.org/packages/Beskar.Leases.Contracts/) |
| **Beskar.Leases.Sqlite** | Single-node and local-cluster WAL-mode SQLite store (`WITHOUT ROWID`, `BEGIN IMMEDIATE`) preserving monotonic fencing tokens across process restarts. | [![NuGet Version](https://img.shields.io/nuget/v/Beskar.Leases.Sqlite.svg)](https://www.nuget.org/packages/Beskar.Leases.Sqlite/) |
| **Beskar.Leases.PostgreSql** | Cluster-ready 1-RTT pipelined `NpgsqlBatch` CTE store (with optional `UNLOGGED` tables), native session `PostgresAdvisoryLeaseStore`, and zero-polling `PostgresListenNotifyBus`. | [![NuGet Version](https://img.shields.io/nuget/v/Beskar.Leases.PostgreSql.svg)](https://www.nuget.org/packages/Beskar.Leases.PostgreSql/) |
| **Beskar.Leases.SqlServer** | Cluster-ready 1-RTT atomic T-SQL store serialized via fail-closed transaction-scoped `sp_getapplock`, plus native session-scoped `SqlServerAppLockLeaseStore`. | [![NuGet Version](https://img.shields.io/nuget/v/Beskar.Leases.SqlServer.svg)](https://www.nuget.org/packages/Beskar.Leases.SqlServer/) |
| **Beskar.Leases.Raft** | Strongly consistent `IRaftStateMachine` (`RaftLeaseStateMachine`) and `RaftLeaseStore` replicating leases, fencing tokens, and binary snapshots over `Beskar.Networking.Raft`. | [![NuGet Version](https://img.shields.io/nuget/v/Beskar.Leases.Raft.svg)](https://www.nuget.org/packages/Beskar.Leases.Raft/) |
| **Beskar.Leases.Mqtt** | Embeddable `MqttLeaseCoordinator` + `MqttLeaseStore` over `Beskar.Mqtt` v5.0 request-reply, plus standalone `MqttLeaseNotificationBus` for zero-polling database wakeups. | [![NuGet Version](https://img.shields.io/nuget/v/Beskar.Leases.Mqtt.svg)](https://www.nuget.org/packages/Beskar.Leases.Mqtt/) |
| **Beskar.Leases.Audit** | Non-blocking `Beskar.Audit` observer bridging lease lifecycle, mode transitions, leadership failovers, and `[Critical]` revocations into tamper-evident SHA-256 hash chains. | [![NuGet Version](https://img.shields.io/nuget/v/Beskar.Leases.Audit.svg)](https://www.nuget.org/packages/Beskar.Leases.Audit/) |

---

## Quick Start

### 1. Declare a Compile-Time `[LeaseCatalog]`

```csharp
using Beskar.Leases.Contracts.Attributes;

[LeaseCatalog(Prefix = "platform")]
[GlobalLease("NightlyReconcile", TtlSeconds = 60, AcquireTimeoutSeconds = 5)]
[KeyedLease("Order", TtlSeconds = 30, AcquireTimeoutSeconds = 5)]
[TableLease("OrdersTable", Schema = "public", Table = "orders", TtlSeconds = 60)]
[SemaphoreLease("StripeWorkers", 3, TtlSeconds = 30, AcquireTimeoutSeconds = 5)]
[TenantLease("Seats", TtlSeconds = 30)]
[PartitionLease("OrderEvents", Stream = "orders", TtlSeconds = 30)]
[LeaderElectionLease("CronScheduler", LeaseDurationSeconds = 15, RetryIntervalMilliseconds = 500)]
public static partial class PlatformLeases;
```

### 2. Wire Up a Backend (Swap With One Line)

```csharp
using Beskar.Leases.Audit;
using Beskar.Leases.DependencyInjection;
using Beskar.Leases.PostgreSql;

services.AddBeskarLeases(b => b
   .WithOwnerId($"api-{Environment.MachineName}")
   .UsePostgreSqlStore(pgConnectionString, o => o.UseUnloggedTables = true)
   .UsePostgreSqlListenNotify(pgConnectionString)
   // Or swap with one line:
   // .UseInMemoryStore()
   // .UseSqliteFile("leases.db")
   // .UseSqlServerStore(sqlServerConnectionString)
   // .UseRaftStore(raftNode, raftStateMachine)
   // .UseMqttCoordinatorStore(mqttClient)
   .WithDefaultTtl(TimeSpan.FromSeconds(30))
   .WithAutoRenew(true)
   .UseBeskarAudit());
```

### 3. Acquire Typed Leases, Enforce Fencing & Run Safe Upgrades

```csharp
using Beskar.Leases.Execution;
using Beskar.Leases.Fencing;

// Scoped exclusive execution linked to lease.LostToken
var result = await PlatformLeases.Order(orderId).RunAsync(manager, async (lease, ct) =>
{
   if (!fencingGuard.TryAccept(lease.Resource, lease.FencingToken))
   {
      throw new InvalidOperationException("Rejected stale zombie writer.");
   }

   await ProcessOrderAsync(orderId, lease.FencingToken.Value, ct);
   return true;
});

if (result.Failed)
{
   logger.LogWarning("Could not acquire order lease: {Error}", result.Error);
}

// Writer-fair Reader-Writer lock with atomic upgrade and downgrade
var readLease = await PlatformLeases.OrdersTable.AcquireReadAsync(manager);

if (readLease.IsSuccess)
{
   await using var rw = readLease.Success;
   var upgraded = await rw.UpgradeToWriteAsync();

   if (upgraded.IsSuccess)
   {
      await MigrateOrdersSchemaAsync(upgraded.Success.Value);
      await rw.DowngradeToReadAsync();
   }
}

// Counting semaphore permit (at most 3 concurrent Stripe workers cluster-wide)
var permitLease = await PlatformLeases.StripeWorkers.AcquirePermitAsync(manager);

if (permitLease.IsSuccess)
{
   await using var permit = permitLease.Success;
   await CallStripeApiAsync(permit.LostToken);
}

// Leader election with automatic failover
await using var election = PlatformLeases.CreateCronSchedulerElection(manager);
await election.RunWhileLeaderAsync(async (lease, leaderCt) =>
{
   await RunCronLoopAsync(lease.FencingToken, leaderCt);
}, stoppingToken);
```

---

## Roslyn Source Generator

`Beskar.Leases.Generator` targets `netstandard2.0` (self-contained single analyzer DLL, zero unpackaged runtime dependencies) and runs automatically when you reference `Beskar.Leases`.

For every `[LeaseCatalog]` partial class (including nested partial types) it generates:

- `RegisteredLeases` - compile-time list of all declared lease member names.
- `[GlobalLease]` and `[SemaphoreLease]` - `static LeaseDescriptor` properties with pre-bound `LeaseMode`, `MaxConcurrency`, TTL, and acquire timeout.
- `[KeyedLease]` - overloaded `string`, `Guid`, `long`, and `int` factory methods returning entity-scoped `LeaseDescriptor` values without reflection.
- `[TableLease]` - `static LeaseDescriptor` for the table plus `<Name>Row(string rowId)` for row-level locks.
- `[TenantLease]` and `[PartitionLease]` - typed `<Name>(string tenantId)` and `<Name>(int partitionId)` factories.
- `[LeaderElectionLease]` - `<Name>Lease` descriptor plus `Create<Name>Election(ILeaseManager, string?)`.
- Compile-time diagnostics **`BSKLSE001`-`BSKLSE007`** catching non-partial catalogs or enclosing types, invalid C# member names or reserved keywords, duplicate or colliding generated members, invalid semaphore concurrency (`< 1`), invalid durations/timeouts, invalid resource segments (`:` / control chars / > 256 chars), and unsupported `file`-local catalog types.

---

## Stores & Adapters Comparison

| Component | Best For | Hot-Path / RTT | Durability & Distribution |
| :--- | :--- | :--- | :--- |
| **`InMemoryLeaseStore`** | Single-binary services, tests, local L1 | `~134 ns` (`0 B`), CPU-sharded | Process memory + binary snapshot export/restore |
| **`SqliteLeaseStore`** | Single-node daemons, edge boxes, crash-safe dev | `~26.9 us` (`:memory:`), WAL file | Local SQLite WAL (`WITHOUT ROWID`, `BEGIN IMMEDIATE`) |
| **`PostgreSqlLeaseStore`** | Stateless multi-node clusters on PostgreSQL | 1-RTT pipelined `NpgsqlBatch` CTEs | Durable fencing table + durable or `UNLOGGED` holders table, server `clock_timestamp()` |
| **`PostgresAdvisoryLeaseStore`** | Session-bound locks auto-released on TCP drop | Native `pg_try_advisory_lock` | Held for live PostgreSQL session + `SEQUENCE` monotonic fencing |
| **`PostgresListenNotifyBus`** | Instant wakeups on PostgreSQL stores | Sub-millisecond `LISTEN`/`NOTIFY` | Lock-guarded ref-counted waiters, automatic reconnect |
| **`SqlServerLeaseStore`** | Enterprise clusters on SQL Server / Azure SQL | 1-RTT atomic T-SQL batch | Fail-closed `sp_getapplock`, SHA-256 clustered keys, binary collation, `SYSUTCDATETIME()` |
| **`SqlServerAppLockLeaseStore`** | Session-bound locks auto-released on disconnect | Native session `sp_getapplock` | Held for live SQL Server connection + `SEQUENCE` monotonic fencing |
| **`RaftLeaseStore`** | Zero-database HA clusters needing consensus | Raft leader quorum commit | `Beskar.Networking.Raft` replicated state machine + snapshots |
| **`MqttLeaseCoordinator` / `MqttLeaseStore`** | Edge/IoT & microservice clusters on `Beskar.Mqtt` | `~37.9 us` (Memory transport) | MQTT v5.0 binary RPC + zero-polling release broadcasts |
| **`MqttLeaseNotificationBus`** | Zero-polling wakeups over any SQL store | `~1.4 ms` handoff over SQLite | `Beskar.Mqtt` v5.0 push bus decoupling DB polling |
| **`AuditLeaseObserver`** | Compliance, incident forensics & SIEM trails | `3.6 ns` filtered / `86 ns` enqueue | Non-blocking bounded channel -> `Beskar.Audit` SHA-256 chain |

---

## Enterprise Safety Guarantees

- **Strict monotonic fencing tokens**: Every acquisition, upgrade, and downgrade advances a per-resource 64-bit counter persisted atomically in every durable store; `FencingGuard.TryAccept` and `TryAdvanceStrict` reject stale zombie operations deterministically.
- **Hard-expiry safety margin**: `ILeaseHandle.LostToken` fires deterministically at TTL expiration (even with `AutoRenew = false`) and can cancel early via `ExpirySafetyMargin` (defaults to `TimeSpan.Zero`; configurable e.g. `2s`) to give critical sections a clean abort window before another node can legally acquire the lock.
- **Writer-fair Reader-Writer locking**: In `InMemoryLeaseStore`, when an exclusive writer waits on a read-locked resource, incoming readers queue behind the writer to eliminate writer starvation (`RaftLeaseStateMachine` disables local pending-writer tracking to guarantee strict leader/follower determinism); single-reader `UpgradeToWriteAsync` and `DowngradeToReadAsync` advance fencing tokens atomically without dropping ownership.
- **Deadlock-free multi-resource locking**: `AcquireAllAsync` deduplicates and sorts resources canonically (`LeaseResource.CompareTo`) before acquiring sequentially, rolling back all acquired handles on any failure or cancellation.
- **Fail-closed storage & validation**: `LeaseValidation` rejects invalid keys, owners, TTLs, and oversized metadata before network roundtrips; SQL adapters validate schema/table identifiers strictly against injection and fail closed if transaction lock acquisition returns an error; `InMemoryLeaseStore` bounds tracked keys via `MaxTrackedResources` and restores binary snapshots atomically all-or-nothing.

---

## Examples

Runnable end-to-end samples live in [`Examples/`](https://github.com/Beskar-Libraries/Beskar.Leases/tree/main/Examples):

- [**Core & Source Generator**](https://github.com/Beskar-Libraries/Beskar.Leases/tree/main/Examples/Beskar.Leases.Example.Core): `[LeaseCatalog]` covering all 7 attributes, `FencingGuard` zombie rejection, writer-fair RW upgrade/downgrade, re-entrant async flow, deadlock-free `AcquireAllAsync`, counting semaphore, `DistributedBarrier`, leader failover, and `RevokeByOwnerAsync`.
- [**Database Adapters**](https://github.com/Beskar-Libraries/Beskar.Leases/tree/main/Examples/Beskar.Leases.Example.Database): Live SQLite WAL multi-node contention, atomic upgrade, and restart monotonic fencing persistence, plus PostgreSQL (`BESKAR_PG_CONN`) and SQL Server (`BESKAR_SQLSERVER_CONN`) live execution or DDL preview.
- [**Raft Consensus Cluster**](https://github.com/Beskar-Libraries/Beskar.Leases/tree/main/Examples/Beskar.Leases.Example.Raft): 3-node in-process `Beskar.Networking.Raft` cluster with leader election, follower `NotLeader` rejection, log replication, binary snapshot compaction & restore, and leader crash failover.
- [**MQTT v5.0 Coordinator & Wakeup Bus**](https://github.com/Beskar-Libraries/Beskar.Leases/tree/main/Examples/Beskar.Leases.Example.Mqtt): Embedded `Beskar.Mqtt` v5.0 broker with `MqttLeaseCoordinator` zero-polling wakeups, remote RW transitions, and `MqttLeaseNotificationBus` accelerating a shared SQLite database store.
- [**Tamper-Evident Audit Trail**](https://github.com/Beskar-Libraries/Beskar.Leases/tree/main/Examples/Beskar.Leases.Example.Audit): Validated DI container (`ValidateScopes = true, ValidateOnBuild = true`) recording 20 lifecycle, transition, failover, and `[Critical]` revocation events verified via `AuditChainVerifier.VerifyAsync`.

---

## Documentation

Detailed reference guides live in [`Documentation/`](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/README.md):

- **Core Guides**
  - [Primitives, Validation & Fencing](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Core/Primitives-And-Fencing.md)
  - [LeaseManager, Patterns & Operations](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Core/LeaseManager-And-Patterns.md)
  - [Source Generator & Telemetry](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Core/Source-Generator-And-Telemetry.md)
- **Adapter Guides**
  - [SQLite Adapter (`Beskar.Leases.Sqlite`)](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Adapters/Sqlite.md)
  - [PostgreSQL Adapter (`Beskar.Leases.PostgreSql`)](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Adapters/PostgreSql.md)
  - [SQL Server Adapter (`Beskar.Leases.SqlServer`)](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Adapters/SqlServer.md)
  - [Raft Consensus Adapter (`Beskar.Leases.Raft`)](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Adapters/Raft.md)
  - [MQTT v5.0 Adapter (`Beskar.Leases.Mqtt`)](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Adapters/Mqtt.md)
  - [Audit Trail Adapter (`Beskar.Leases.Audit`)](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/Documentation/Adapters/Audit.md)

---

## Performance Benchmarks

Measured on **Windows 11**, **AMD Ryzen 9 9950X3D2 (4.29 GHz)**, **.NET 11.0.0** (`X64 RyuJIT x86-64-v4`), `BenchmarkDotNet v0.16.0-preview.2` (`[MemoryDiagnoser]`). Reproduce via [`Benchmarks/`](https://github.com/Beskar-Libraries/Beskar.Leases/tree/main/Benchmarks).

| Method | Mean | Error | Allocated |
| :--- | ---: | ---: | ---: |
| `AuditObserverFilteredHotPath` | 3.59 ns | 0.15 ns | 0 B |
| `FencingGuardHotAccept` | 12.39 ns | 0.46 ns | 0 B |
| `GeneratedCatalogResourceHash64` | 17.26 ns | 0.55 ns | 0 B |
| `AuditObserverEnqueueHotPath` | 85.99 ns | 18.90 ns | 112 B |
| `InMemoryStoreReadAcquireAndRelease` | 128.37 ns | 3.63 ns | 0 B |
| `InMemoryStoreSemaphoreAcquireAndRelease` | 133.84 ns | 2.51 ns | 0 B |
| `InMemoryStoreAcquireAndRelease` | 134.09 ns | 1.30 ns | 0 B |
| `InMemoryManagerAcquireAndDispose` | 294.98 ns | 9.98 ns | 344 B |
| `InMemoryStoreUpgradeDowngrade` | 298.06 ns | 4.69 ns | 0 B |
| `InMemoryManagerReentrantAcquire` | 497.02 ns | 13.26 ns | 528 B |
| `SqliteStoreAcquireAndRelease` | 26.91 us | 1.86 us | 10,680 B |
| `MqttCoordinatorAcquireAndRelease` | 37.95 us | 2.40 us | 23,709 B |

---

## License

Beskar.Leases is free and open-source software licensed under the [MIT License](https://github.com/Beskar-Libraries/Beskar.Leases/blob/main/LICENSE.md).

Disclaimer: Beskar.Leases is an independent, free, open-source software project and is not affiliated with, endorsed by, or sponsored by The Walt Disney Company or Lucasfilm Ltd.
