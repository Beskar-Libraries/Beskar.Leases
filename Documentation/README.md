# Beskar.Leases Documentation

Reference guides for core primitives, coordination patterns, source generation, telemetry, and every storage or transport adapter in `Beskar.Leases`.

## Core Guides

- [Primitives, Validation & Fencing](Core/Primitives-And-Fencing.md) - `LeaseResource`, `FencingToken`, `FencingGuard`, `LeaseDescriptor`, `LeaseValidation`, `LeaseBinaryCodec`, and `LeaseError`.
- [LeaseManager, Patterns & Operations](Core/LeaseManager-And-Patterns.md) - `LeaseBuilder`, DI setup, exclusive locks, writer-fair RW upgrades/downgrades, counting semaphores, re-entrancy, deadlock-free multi-locks, `DistributedBarrier`, `LeaderElectionRunner`, and owner eviction.
- [Source Generator & Telemetry](Core/Source-Generator-And-Telemetry.md) - `[LeaseCatalog]` attributes, generated members, diagnostics `BSKLSE001`-`BSKLSE005`, OpenTelemetry `Meter("Beskar.Leases")`, and `ILeaseObserver`.

## Adapter Guides

- [SQLite (`Beskar.Leases.Sqlite`)](Adapters/Sqlite.md) - Local WAL-mode and in-memory SQLite lease store.
- [PostgreSQL (`Beskar.Leases.PostgreSql`)](Adapters/PostgreSql.md) - 1-RTT pipelined CTE store, `UNLOGGED` tables, session advisory locks, and `LISTEN`/`NOTIFY` wakeups.
- [SQL Server (`Beskar.Leases.SqlServer`)](Adapters/SqlServer.md) - 1-RTT atomic T-SQL store with fail-closed `sp_getapplock` serialization and session app locks.
- [Raft Consensus (`Beskar.Leases.Raft`)](Adapters/Raft.md) - Strongly consistent `Beskar.Networking.Raft` state machine, log replication, snapshots, and failover.
- [MQTT v5.0 (`Beskar.Leases.Mqtt`)](Adapters/Mqtt.md) - Embeddable MQTT coordinator store and standalone zero-polling wakeup bus.
- [Tamper-Evident Audit (`Beskar.Leases.Audit`)](Adapters/Audit.md) - Non-blocking `Beskar.Audit` observer mapping lease events into SHA-256 hash chains.
