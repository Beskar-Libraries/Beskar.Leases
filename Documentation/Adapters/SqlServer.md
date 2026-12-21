# SQL Server Adapter (`Beskar.Leases.SqlServer`)

`Beskar.Leases.SqlServer` delivers cluster-ready distributed locking on SQL Server and Azure SQL via `Microsoft.Data.SqlClient`, offering both durable fencing-token leases and native session-scoped `sp_getapplock` locks.

## 1. Durable Fencing-Token Store (`SqlServerLeaseStore`)

- **Single-roundtrip (`1-RTT`) atomic T-SQL batches**: Acquires, upgrades, and downgrades execute in one database round-trip serialized per resource via transaction-scoped `sp_getapplock` using SHA-256 lock names.
- **Authoritative server clock**: Lease timestamps and expiry checks default to SQL Server's `SYSUTCDATETIME()` (`UseClientClock = true` opts into client `TimeProvider` for deterministic single-process tests).
- **900-byte-safe clustered keys & binary collation**: Primary keys cluster on `ResourceHash BINARY(32)` (SHA-256 of canonical resource) and `(ResourceHash, LeaseId)`, with `COLLATE Latin1_General_100_BIN2` on `ResourceScope`, `ResourceKey`, `LeaseId`, and `OwnerId` for case-sensitive ordinal equality.
- **Fail-closed lock & schema serialization**: Every mutating batch and `CreateSchemaSql` verifies the `sp_getapplock` return code (`>= 0`) and explicitly rolls back and throws on negative error codes rather than continuing without mutual exclusion.
- **Full primitive parity**: Exclusive locks, reader-writer locks with atomic upgrade/downgrade, counting semaphores, strictly monotonic 64-bit fencing tokens, inspection, owner listing, force revocation, and bulk owner eviction.
- **Strict identifier validation**: `SchemaName` and `TablePrefix` are validated strictly before precompiling `SqlServerLeaseSql`.

```csharp
using Beskar.Leases.Execution;
using Beskar.Leases.SqlServer;

await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId("worker-sql-01")
   .UseSqlServerStore(connectionString, o =>
   {
      o.SchemaName = "dbo";
      o.TablePrefix = "BeskarLeases";
      o.AutoCreateSchema = true;
   })
   .Build();
```

## 2. Native Session App Locks (`SqlServerAppLockLeaseStore`)

For exclusive and shared reader locks bound directly to a live SQL Server session (automatically released by SQL Server on disconnect or process crash), using fixed-length case-sensitive SHA-256 `sp_getapplock` names, per-connection serialization, and cluster-wide monotonic fencing tokens via a SQL Server `SEQUENCE` (`FenceSequence` / `CreateSequenceSql`). Because `sp_getapplock` cannot atomically downgrade exclusive locks to shared without dropping the lock, `DowngradeAsync` fails closed with `InvalidModeTransition` (use `SqlServerLeaseStore` for atomic downgrades):

```csharp
await using var manager = LeaseManager.CreateBuilder()
   .WithOwnerId("worker-sql-02")
   .UseSqlServerAppLocks(connectionString)
   .Build();
```

> [!NOTE]
> Unlike the other adapters, `Beskar.Leases.SqlServer` does not declare `<IsAotCompatible>true</IsAotCompatible>` because `Microsoft.Data.SqlClient` is not NativeAOT trim-compatible.
