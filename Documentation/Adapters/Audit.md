# Audit Trail Adapter (`Beskar.Leases.Audit`)

`Beskar.Leases.Audit` bridges `Beskar.Leases` lifecycle events into `Beskar.Audit` tamper-evident SHA-256 hash chains without adding blocking I/O to lock acquisition or release hot paths.

## Architecture

- **Non-blocking hot path**: `AuditLeaseObserver.OnEvent(in LeaseEvent)` evaluates filtering (`~3.6 ns`, `0 B` when skipped), resolves actor and scope synchronously on the calling thread, and enqueues into a bounded FIFO `Channel<LeaseAuditWorkItem>` via `TryWrite` (`~86 ns`).
- **Deterministic flushing & graceful drain**: Call `await auditObserver.FlushAsync()` to wait until every previously enqueued event is persisted to `IAuditRecorder`. Disposing the observer (or DI `ServiceProvider`) drains all queued events before completing.
- **High-signal defaults**: Routine renewals (`AuditRenewals`) and transient immediate contentions (`AuditContentions`) default to `false` to prevent log noise, while administrative revocations (`ForceRevoked`, `OwnerRevoked`), leadership transitions (`LeaderElected`, `LeaderSteppedDown`), unexpected losses (`Lost`), and `StoreError` are always audited.

## Usage (Dependency Injection)

```csharp
using Beskar.Audit.Contracts.Enums;
using Beskar.Audit.DependencyInjection;
using Beskar.Audit.Sinks.DependencyInjection;
using Beskar.Leases.Audit;
using Beskar.Leases.DependencyInjection;

services.AddBeskarAudit(o => o.HashChainMode = AuditHashChainMode.InRecorder)
   .AddInMemorySink();

services.AddBeskarLeasesAudit(o =>
{
   o.ScopeId = "prod-cluster";
   o.AuditRenewals = false;
   o.AuditContentions = false;
   o.ActorResolver = evt => CurrentPrincipalId() ?? evt.OwnerId;
});

services.AddBeskarLeases(b => b
   .WithOwnerId("api-01")
   .UseInMemoryStore());
```

You can also wire auditing directly inside `LeaseBuilder`:

- `builder.UseBeskarAudit(configure)` (resolves `IAuditRecorder` from DI)
- `builder.UseBeskarAudit(auditRecorder, configure)` (standalone without DI)
- `builder.UseBeskarAudit(observer)` (caller-managed `AuditLeaseObserver`)

## Event Codes & Default Severities

| `LeaseEventKind` | Audit `EventCode` | Default `AuditSeverity` |
| :--- | :--- | :--- |
| `Acquired` | `lease.acquired` | `Info` (`LifecycleSeverity`) |
| `Reentered` | `lease.reentered` | `Info` (`LifecycleSeverity`) |
| `Released` | `lease.released` | `Info` (`LifecycleSeverity`) |
| `Renewed` | `lease.renewed` | `Trace` (`RenewalSeverity`, opt-in) |
| `Contended` | `lease.contended` | `Warning` (`ContentionSeverity`, opt-in) |
| `TimedOut` | `lease.timed_out` | `Warning` (`ContentionSeverity`) |
| `Upgraded` | `lease.upgraded` | `Notice` (`ModeTransitionSeverity`) |
| `Downgraded` | `lease.downgraded` | `Notice` (`ModeTransitionSeverity`) |
| `LeaderElected` | `lease.leader.elected` | `Notice` (`LeadershipSeverity`) |
| `LeaderSteppedDown` | `lease.leader.stepped_down` | `Notice` (`LeadershipSeverity`) |
| `Lost` | `lease.lost` | `Warning` (`LossSeverity`) |
| `StoreError` | `lease.store_error` | `Warning` (`LossSeverity`) |
| `ForceRevoked` | `lease.force_revoked` | `Critical` (`RevocationSeverity`) |
| `OwnerRevoked` | `lease.owner_revoked` | `Critical` (`RevocationSeverity`) |
