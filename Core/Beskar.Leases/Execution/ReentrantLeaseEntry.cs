using Beskar.Leases.Contracts.Interfaces;

namespace Beskar.Leases.Execution;

internal sealed class ReentrantLeaseEntry
{
   public required ILeaseHandle RootHandle { get; init; }
   public required ReentrantFlowScope Scope { get; init; }
   public required int SlotIndex { get; init; }

   public int ReferenceCount;

   public void Detach()
      => Volatile.Write(ref Scope.OwnedEntries[SlotIndex], null);
}
