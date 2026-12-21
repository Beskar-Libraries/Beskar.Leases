using Beskar.Leases.DependencyInjection;
using Beskar.Networking.Raft;

namespace Beskar.Leases.Raft;

/// <summary>
/// C# 14 builder extensions for swapping <see cref="RaftLeaseStore"/> into <see cref="LeaseBuilder"/>.
/// </summary>
public static class RaftLeaseBuilderExtensions
{
   extension(LeaseBuilder builder)
   {
      /// <summary>Configures a linearizable Raft-replicated <see cref="RaftLeaseStore"/>.</summary>
      public LeaseBuilder UseRaftStore(RaftNode node, RaftLeaseStateMachine stateMachine)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(node);
         ArgumentNullException.ThrowIfNull(stateMachine);

         return builder.UseStore((_, clock) => new RaftLeaseStore(node, stateMachine, clock), ownsStore: true);
      }
   }
}
