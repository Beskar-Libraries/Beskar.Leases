using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Contracts.Models;

/// <summary>
/// Structured telemetry event delivered to <see cref="Interfaces.ILeaseObserver"/> implementations.
/// </summary>
public readonly record struct LeaseEvent(
   LeaseEventKind Kind,
   LeaseResource Resource,
   LeaseMode Mode,
   string OwnerId,
   FencingToken FencingToken,
   DateTimeOffset TimestampUtc,
   TimeSpan Duration,
   LeaseErrorCode? ErrorCode = null,
   string? TargetOwnerId = null);
