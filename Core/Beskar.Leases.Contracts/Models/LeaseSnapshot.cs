using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Contracts.Models;

/// <summary>
/// Read-only inspection snapshot of a single active lease holder for diagnostics and admin tooling.
/// </summary>
public sealed record LeaseSnapshot(
   LeaseResource Resource,
   LeaseMode Mode,
   string OwnerId,
   string LeaseId,
   FencingToken FencingToken,
   DateTimeOffset AcquiredAtUtc,
   DateTimeOffset ExpiresAtUtc,
   int MaxConcurrency,
   string? Metadata);
