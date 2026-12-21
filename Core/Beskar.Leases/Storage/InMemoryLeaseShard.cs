using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Storage;

internal sealed class InMemoryLeaseShard
{
   public readonly Lock Gate = new();
   public readonly Dictionary<LeaseResource, InMemoryResourceState> Resources = [];
   public ulong EvictedFencingFloor;
}
