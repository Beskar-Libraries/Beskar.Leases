using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Distributed cluster synchronization barrier allowing <see cref="ParticipantCount"/> nodes
/// to rendezvous at a numbered phase before proceeding together.
/// </summary>
public interface IDistributedBarrier
{
   /// <summary>Gets the logical barrier name.</summary>
   public string Name { get; }

   /// <summary>Gets the number of cluster participants required to trip the barrier.</summary>
   public int ParticipantCount { get; }

   /// <summary>
   /// Registers this node's arrival at <paramref name="phase"/> and waits until all
   /// <see cref="ParticipantCount"/> participants have arrived or <paramref name="timeout"/> elapses.
   /// Returns the monotonic fencing token of this node's arrival slot.
   /// </summary>
   public ValueTask<Result<FencingToken, LeaseError>> ArriveAndWaitAsync(
      int phase,
      TimeSpan timeout,
      CancellationToken ct = default);
}
