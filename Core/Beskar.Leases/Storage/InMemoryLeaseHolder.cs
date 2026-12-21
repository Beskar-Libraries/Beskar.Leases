using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Storage;

internal struct InMemoryLeaseHolder
{
   public required string OwnerId { get; init; }
   public required string LeaseId { get; init; }

   public required LeaseMode Mode { get; init; }
   public required FencingToken FencingToken { get; init; }

   public required long AcquiredAtUtcTicks { get; init; }
   public required long ExpiresAtUtcTicks { get; set; }

   public required int MaxConcurrency { get; init; }
   public string? Metadata { get; init; }
}
