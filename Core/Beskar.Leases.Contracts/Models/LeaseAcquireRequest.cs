using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Contracts.Models;

/// <summary>
/// Parameters passed to <see cref="Interfaces.ILeaseStore.TryAcquireAsync"/>.
/// </summary>
public readonly record struct LeaseAcquireRequest(
   LeaseResource Resource,
   LeaseMode Mode,
   string OwnerId,
   string LeaseId,
   TimeSpan Ttl,
   int MaxConcurrency = 1,
   string? Metadata = null);
