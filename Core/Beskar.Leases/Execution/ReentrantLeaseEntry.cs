using System.Collections.Concurrent;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Execution;

internal sealed class ReentrantLeaseEntry
{
   public required ILeaseHandle RootHandle { get; init; }
   public required ConcurrentDictionary<LeaseResource, ReentrantLeaseEntry> FlowMap { get; init; }

   public int ReferenceCount;
}
