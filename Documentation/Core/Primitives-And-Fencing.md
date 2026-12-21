# Primitives, Validation & Fencing

`Beskar.Leases.Contracts` provides reflection-free, value-type primitives shared across the core engine, source generator, and every adapter.

## `LeaseResource`

`LeaseResource(LeaseResourceKind Kind, string Scope, string Key)` is an allocation-free, canonically comparable (`IComparable<LeaseResource>`) and span-formattable (`ISpanFormattable`) resource identifier.

| Factory | `LeaseResourceKind` | Canonical Key Format |
| :--- | :--- | :--- |
| `LeaseResource.Global("nightly")` | `Global` | `Global:global:nightly` |
| `LeaseResource.Entity("order", 42)` | `Entity` | `Entity:order:42` |
| `LeaseResource.Table("public", "orders")` | `Table` | `Table:public:orders` |
| `LeaseResource.TableRow("public", "orders", "r-1")` | `TableRow` | `TableRow:public.orders:r-1` |
| `LeaseResource.Partition("events", 3)` | `Partition` | `Partition:events:3` |
| `LeaseResource.Tenant("acme", "seats")` | `Tenant` | `Tenant:acme:seats` |
| `LeaseResource.Custom("billing", "batch-9")` | `Custom` | `Custom:billing:batch-9` |

`ComputeHash64()` computes a deterministic, zero-allocation 64-bit FNV-1a hash used for CPU sharding, PostgreSQL advisory lock keys, and MQTT release topic routing.

## `FencingToken` & `FencingGuard`

Every lease grant, upgrade, and downgrade advances a strictly monotonic 64-bit `FencingToken` (`ISpanFormattable`, `ISpanParsable<FencingToken>`). Pass the token to downstream storage or side-effect services and guard mutations with `FencingGuard`:

```csharp
var guard = new FencingGuard();

// Accepts token >= high-water mark (advances mark when strictly greater)
if (!guard.TryAccept(resource, token))
{
   return Results.Conflict("Stale fencing token from zombie holder.");
}

// Or require strictly higher token on every transition
var advanced = guard.TryAdvanceStrict(resource, token);
```

- `FencingToken.Zero` (`IsValid == false`) is always rejected by `FencingGuard`.
- `FencingGuard.TryRemove(resource)` clears retired keys to bound memory over long uptimes.

## `LeaseValidation` & `LeaseError`

All stores and managers validate inputs fail-closed via `LeaseValidation`:

- `LeaseResource`: valid `LeaseResourceKind` (`1..7`), non-empty `Scope` and `Key` (`<= 256` chars each), no control characters or `:`.
- `OwnerId` and `LeaseId`: non-empty, `<= 256` chars, no control characters.
- `Ttl`: strictly positive (`> TimeSpan.Zero`).
- `Metadata`: optional, `<= 1024` chars when supplied.
- `LeaseMode`: valid enum (`Exclusive = 1`, `Read = 2`, `Semaphore = 3`), with `MaxConcurrency >= 1`.

Failures are returned via `Beskar.Memory.Results.Result<T, LeaseError>` / `VoidResult<LeaseError>` without throwing exceptions on expected contention (`AlreadyHeld`, `Timeout`, `LeaseLost`, `UpgradeBlocked`, `InvalidModeTransition`, `NotLeader`, `InvalidResource`, `StoreUnavailable`, `StoreDisposed`, `CorruptedData`, `Cancelled`).

## `LeaseBinaryCodec`

`LeaseBinaryCodec` provides bounded, span-based binary serialization for resources, grants, snapshots, and UTF-8 strings (`MaxStringByteLength = 4096`) shared across `InMemoryLeaseStore` snapshots, `Beskar.Leases.Raft`, and `Beskar.Leases.Mqtt`.
