using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Contracts.Models;

/// <summary>
/// Authoritative lease grant returned upon successful acquisition, upgrade, or downgrade.
/// </summary>
public readonly record struct LeaseGrant(
   LeaseResource Resource,
   LeaseMode Mode,
   string OwnerId,
   string LeaseId,
   FencingToken FencingToken,
   DateTimeOffset AcquiredAtUtc,
   DateTimeOffset ExpiresAtUtc,
   int ActiveHolders,
   int MaxConcurrency);
