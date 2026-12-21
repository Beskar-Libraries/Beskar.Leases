namespace Beskar.Leases.Contracts.Models;

/// <summary>
/// Per-call overrides when acquiring a distributed lease.
/// </summary>
public readonly record struct LeaseAcquireOptions(
   TimeSpan? Ttl = null,
   TimeSpan? AcquireTimeout = null,
   bool? AutoRenew = null,
   string? Metadata = null,
   bool AllowReentry = false);
