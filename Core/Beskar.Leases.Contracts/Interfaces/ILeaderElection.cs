using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Cluster-wide singleton leader election runner providing automatic failover,
/// monotonic leadership fencing tokens, and immediate <see cref="CancellationToken"/> cancellation on leadership loss.
/// </summary>
public interface ILeaderElection : IAsyncDisposable
{
   /// <summary>Gets the election resource.</summary>
   public LeaseResource Resource { get; }

   /// <summary>Gets a value indicating whether this node is currently the active leader.</summary>
   public bool IsLeader { get; }

   /// <summary>Gets the active leader lease handle while leading, or <see langword="null"/> while standing by.</summary>
   public ILeaseHandle? CurrentLease { get; }

   /// <summary>
   /// Continuously competes for leadership on <see cref="Resource"/> and invokes <paramref name="onLeading"/>
   /// whenever elected, passing the active leader <see cref="ILeaseHandle"/> and a leadership-scoped
   /// <see cref="CancellationToken"/> that cancels immediately if leadership is lost or <paramref name="ct"/> cancels.
   /// </summary>
   public Task RunWhileLeaderAsync(
      Func<ILeaseHandle, CancellationToken, Task> onLeading,
      CancellationToken ct = default);
}
