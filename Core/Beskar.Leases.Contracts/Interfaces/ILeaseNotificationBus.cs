using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Optional cross-node release notification bus (such as PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c> or <c>Beskar.Mqtt</c>)
/// enabling zero-polling wakeup of waiting cluster nodes whenever any database-backed lease is released, downgraded, or revoked.
/// </summary>
public interface ILeaseNotificationBus : IAsyncDisposable
{
   /// <summary>Broadcasts that a holder on <paramref name="resource"/> was released, downgraded, or revoked.</summary>
   public ValueTask PublishReleasedAsync(LeaseResource resource, CancellationToken ct = default);

   /// <summary>
   /// Waits until a release broadcast arrives for <paramref name="resource"/> or <paramref name="timeout"/> elapses.
   /// Returns <see langword="true"/> if signaled; <see langword="false"/> if timed out.
   /// </summary>
   public ValueTask<bool> WaitForReleaseAsync(LeaseResource resource, TimeSpan timeout, CancellationToken ct = default);
}
