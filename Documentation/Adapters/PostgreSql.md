# PostgreSQL Adapter (`Beskar.Leases.PostgreSql`)

`Beskar.Leases.PostgreSql` delivers cluster-ready distributed locking on PostgreSQL via `Npgsql`, supporting both durable fencing-token leases and native session-scoped advisory locks plus zero-polling `LISTEN`/`NOTIFY` release wakeups.

## 1. Durable Fencing-Token Store (`PostgreSqlLeaseStore`)

- **Single-roundtrip (`1-RTT`) pipelined `NpgsqlBatch`**: Acquires, upgrades, and downgrades serialize via PostgreSQL's disjoint two-integer `pg_advisory_xact_lock(classId, objId)` derived from SHA-256 over `(SchemaName, TablePrefix, Resource)` and execute atomic CTEs inside one network round-trip.
- **Authoritative server clock**: Lease expiration and timestamps default to PostgreSQL's `clock_timestamp()` to eliminate multi-node clock skew (`UseClientClock = true` opts into client `TimeProvider` for single-process deterministic testing).
- **Optional `UNLOGGED` holders table**: Set `UseUnloggedTables = true` to mark the active-holders table `UNLOGGED` for high-throughput ephemeral locks; the fencing-watermark table is always created WAL-logged so fencing tokens never regress after a PostgreSQL crash.
- **Strict identifier validation**: `SchemaName` (1..48 chars) and `TablePrefix` (1..44 chars, keeping generated index names within PostgreSQL's 63-byte `NAMEDATALEN` limit) are validated strictly against SQL injection when precompiling `PostgreSqlLeaseSql`.

```csharp
using Beskar.Leases.Execution;
using Beskar.Leases.PostgreSql;

await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId("api-pod-01")
   .UsePostgreSqlStore(connectionString, o =>
   {
      o.SchemaName = "public";
      o.TablePrefix = "beskar_leases";
      o.UseUnloggedTables = true;
      o.AutoCreateSchema = true;
   })
   .UsePostgreSqlListenNotify(connectionString, channelName: "beskar_leases_released")
   .Build();
```

Shared `NpgsqlDataSource` overloads are also provided for both `UsePostgreSqlStore(dataSource, ...)` and `UsePostgreSqlListenNotify(dataSource, ...)`.

## 2. Native Session Advisory Locks (`PostgresAdvisoryLeaseStore`)

For exclusive and shared reader locks whose lifetime should bind strictly to a live PostgreSQL TCP session (automatically released by PostgreSQL if the worker crashes or loses network connectivity), with collision-resistant SHA-256 advisory lock keys, per-connection serialization, and cluster-wide monotonic fencing tokens backed by a PostgreSQL `SEQUENCE` (`FenceSequence` / `CreateSequenceSql`):

```csharp
await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId("worker-01")
   .UsePostgreSqlAdvisoryLocks(connectionString)
   .Build();
```

## 3. Zero-Polling Wakeups (`PostgresListenNotifyBus`)

`PostgresListenNotifyBus` maintains a single background `LISTEN` connection and broadcasts `NOTIFY` on lock release and downgrade, waking contended workers across pods immediately with ref-counted waiter cleanup so cancelled waits never leak memory.
