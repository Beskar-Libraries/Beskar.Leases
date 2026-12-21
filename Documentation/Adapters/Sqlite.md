# SQLite Adapter (`Beskar.Leases.Sqlite`)

`Beskar.Leases.Sqlite` provides a durable, NativeAOT-compatible `SqliteLeaseStore` for single-binary services, edge boxes, and local multi-process workloads using `Microsoft.Data.Sqlite`.

## Features

- **`WITHOUT ROWID` schema** with `BEGIN IMMEDIATE` write transactions preventing lock-upgrade deadlocks under concurrent processes.
- **Persistent monotonic fencing tokens** stored in a dedicated counter table so tokens never regress across process restarts.
- **WAL mode + `PRAGMA synchronous = FULL` + busy timeout** enabled by default (`SqliteLeaseStoreOptions.ForFile(...)`) for power-loss durability of fencing-token watermarks (`FullSynchronousWal = false` opts into `PRAGMA synchronous = NORMAL` if relaxed durability is acceptable).
- **Full primitive parity**: exclusive locks, reader-writer locks with atomic upgrade/downgrade, counting semaphores, inspection, owner listing, force revocation, and bulk owner eviction.

## Configuration

```csharp
using Beskar.Leases.Execution;
using Beskar.Leases.Sqlite;

// Local WAL file
await using var fileManager = LeaseManager.CreateBuilder()
   .WithOwnerId("edge-node-01")
   .UseSqliteFile("data/leases.db", o =>
   {
      o.TablePrefix = "beskar_leases";
      o.BusyTimeoutMilliseconds = 5_000;
   })
   .Build();

// Isolated in-memory SQLite database (ideal for integration testing)
await using var memoryManager = LeaseManager.CreateBuilder()
   .WithOwnerId("test-node")
   .UseSqliteInMemory()
   .Build();

// Custom connection string
await using var customManager = LeaseManager.CreateBuilder()
   .WithOwnerId("edge-node-02")
   .UseSqliteStore("Data Source=custom.db;Cache=Shared")
   .Build();
```

## Pairing With Push Wakeups

Attach `MqttLeaseNotificationBus` (from `Beskar.Leases.Mqtt`) alongside `UseSqliteFile(...)` when multiple processes share a SQLite database and require sub-millisecond release handoffs without aggressive polling.
