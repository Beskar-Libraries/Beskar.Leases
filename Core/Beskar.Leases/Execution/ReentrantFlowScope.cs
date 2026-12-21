namespace Beskar.Leases.Execution;

internal sealed class ReentrantFlowScope
{
   public ReentrantFlowScope(ReentrantLeaseEntry[] inherited, int ownedCapacity)
   {
      Inherited = inherited;
      OwnedEntries = ownedCapacity > 0 ? new ReentrantLeaseEntry?[ownedCapacity] : [];
   }

   public ReentrantLeaseEntry[] Inherited { get; }

   public ReentrantLeaseEntry?[] OwnedEntries { get; }
}
