using Beskar.Leases.Contracts.Enums;

namespace Beskar.Leases.Contracts.Primitives;

/// <summary>
/// Allocation-free typed lease descriptor pairing a <see cref="LeaseResource"/> with default mode,
/// semaphore concurrency cap, TTL, and acquisition timeout. Emitted by <c>[LeaseCatalog]</c> source generators
/// or constructed directly for fluent acquisition.
/// </summary>
public readonly record struct LeaseDescriptor(
   LeaseResource Resource,
   LeaseMode DefaultMode = LeaseMode.Exclusive,
   int MaxConcurrency = 1,
   TimeSpan? DefaultTtl = null,
   TimeSpan? DefaultAcquireTimeout = null);
