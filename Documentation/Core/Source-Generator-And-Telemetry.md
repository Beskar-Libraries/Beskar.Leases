# Source Generator & Telemetry

## Compile-Time `[LeaseCatalog]` Source Generator

`Beskar.Leases.Generator` is bundled directly inside the `Beskar.Leases` NuGet package (`analyzers/dotnet/cs/Beskar.Leases.Generator.dll`) as a self-contained `netstandard2.0` incremental Roslyn generator.

Annotate a `static partial class` (top-level or nested inside `partial` containing types) with `[LeaseCatalog]` and any combination of the 7 lease attributes:

```csharp
using Beskar.Leases.Contracts.Attributes;

[LeaseCatalog(Prefix = "billing")]
[GlobalLease("NightlyClose", TtlSeconds = 120, AcquireTimeoutSeconds = 10)]
[KeyedLease("Invoice", TtlSeconds = 30, AcquireTimeoutSeconds = 5)]
[TableLease("InvoicesTable", Schema = "public", Table = "invoices", TtlSeconds = 60)]
[SemaphoreLease("PayoutWorkers", 4, TtlSeconds = 30)]
[TenantLease("Quota", TtlSeconds = 30)]
[PartitionLease("SettlementStream", Stream = "settlements", TtlSeconds = 30)]
[LeaderElectionLease("BillingScheduler", LeaseDurationSeconds = 15, RetryIntervalMilliseconds = 500)]
public static partial class BillingLeases;
```

### Generated Members

| Attribute | Generated API |
| :--- | :--- |
| All catalogs | `public static IReadOnlyList<string> RegisteredLeases { get; }` |
| `[GlobalLease("X")]` | `public static LeaseDescriptor X { get; }` |
| `[SemaphoreLease("X", N)]` | `public static LeaseDescriptor X { get; }` (`LeaseMode.Semaphore`, `MaxConcurrency = N`) |
| `[KeyedLease("X")]` | `X(string id)`, `X(Guid id)`, `X(long id)`, `X(int id)` |
| `[TableLease("X")]` | `public static LeaseDescriptor X { get; }` and `XRow(string rowId)` |
| `[TenantLease("X")]` | `X(string tenantId)` |
| `[PartitionLease("X")]` | `X(int partitionId)` |
| `[LeaderElectionLease("X")]` | `XLease` descriptor and `CreateXElection(ILeaseManager manager, string? metadata = null)` |

Every generated `LeaseDescriptor` pairs directly with `LeaseDescriptorExtensions`: `.AcquireAsync(manager)`, `.TryAcquireAsync(manager)`, `.AcquireReadAsync(manager)`, `.AcquireWriteAsync(manager)`, `.AcquirePermitAsync(manager)`, and `.RunAsync(manager, work)`.

### Compiler Diagnostics

| ID | Severity | Meaning |
| :--- | :--- | :--- |
| `BSKLSE001` | Error | `[LeaseCatalog]` class (or an enclosing type) is not declared `partial`. |
| `BSKLSE002` | Error | Lease member name is empty, not a valid C# identifier, or a C# reserved keyword. |
| `BSKLSE003` | Error | Duplicate or colliding generated lease member name (including `RegisteredLeases`, catalog type name, `<Name>Row`, `<Name>Lease`, or `Create<Name>Election`). |
| `BSKLSE004` | Error | `[SemaphoreLease]` specifies `MaxConcurrency < 1`. |
| `BSKLSE005` | Error | Negative or non-positive TTL, acquire timeout, lease duration, or retry interval. |
| `BSKLSE006` | Error | Resource segment (`Prefix`, `Schema`, `Table`, or `Stream`) exceeds 256 characters or contains `:` or control characters. |
| `BSKLSE007` | Error | `[LeaseCatalog]` class (or an enclosing type) uses the `file` modifier, which cannot span generated partial source files. |

## OpenTelemetry Metrics (`LeaseMetrics`)

Subscribe to meter `"Beskar.Leases"` (version `11.0.0`):

| Instrument | Type | Unit | Tags |
| :--- | :--- | :--- | :--- |
| `beskar.leases.acquisitions` | Counter | `{lease}` | `kind`, `mode` |
| `beskar.leases.contentions` | Counter | `{event}` | `kind`, `reason` (`held` / `timeout`) |
| `beskar.leases.renewals` | Counter | `{operation}` | `kind`, `result` (`ok` / `lost`) |
| `beskar.leases.mode_transitions` | Counter | `{operation}` | `kind`, `direction` (`upgrade` / `downgrade`) |
| `beskar.leases.releases` | Counter | `{lease}` | `kind` |
| `beskar.leases.losses` | Counter | `{lease}` | `kind` |
| `beskar.leases.store_errors` | Counter | `{error}` | `code` |
| `beskar.leases.acquire_wait_duration` | Histogram | `ms` | `kind` |

## Lifecycle Observer (`ILeaseObserver`)

Register observers at build time (`builder.AddObserver(...)`), in DI (`services.AddSingleton<ILeaseObserver, ...>()`), or dynamically at runtime via `using var sub = manager.Subscribe(observer)`. Observers receive every `LeaseEvent` synchronously by `in` reference, with exceptions isolated so a misbehaving observer never disrupts lock release or renewal.
