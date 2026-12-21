# PostgreSQL Adapter (`Beskar.Leases.PostgreSql`)

`Beskar.Leases.PostgreSql` delivers cluster-ready distributed locking on PostgreSQL via `Npgsql`, supporting both durable fencing-token leases and native session-scoped advisory locks plus zero-polling `LISTEN`/`NOTIFY` release wakeups.

## 1. Durable Fencing-Token Store (`PostgreSqlLeaseStore`)

- **Single-roundtrip (`1-RTT`) pipelined `NpgsqlBatch`**: Acquires, upgrades, and downgrades acquire a transaction-scoped `pg_advisory_xact_lock(hashtextextended(...))` and execute atomic CTEs inside one network round-trip.
- **Optional `UNLOGGED` tables**: Set `UseUnloggedTables = true` to skip PostgreSQL WAL fsyncs for ephemeral high-throughput locks while keeping full transactional atomicity and monotonic fencing tokens.
- **Strict identifier validation**: `SchemaName` and `TablePrefix` are validated strictly against SQL injection when precompiling `PostgreSqlLeaseSql`.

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

For exclusive and shared reader locks whose lifetime should bind strictly to a live PostgreSQL TCP session (automatically released by PostgreSQL if the worker crashes or loses network connectivity):

```csharp
await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId("worker-01")
   .UsePostgreSqlAdvisoryLocks(connectionString)
   .Build();
```

## 3. Zero-Polling Wakeups (`PostgresListenNotifyBus`)

`PostgresListenNotifyBus` maintains a single background `LISTEN` connection and broadcasts `NOTIFY` on lock release and downgrade, waking contended workers across pods immediately with ref-counted waiter cleanup so cancelled waits never leak memory.
