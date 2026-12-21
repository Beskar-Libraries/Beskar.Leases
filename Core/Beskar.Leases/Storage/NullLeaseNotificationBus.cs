using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Storage;

/// <summary>
/// No-op <see cref="ILeaseNotificationBus"/> used when no cross-node push wakeup bus is configured.
/// </summary>
public sealed class NullLeaseNotificationBus : ILeaseNotificationBus
{
   /// <summary>Gets the shared singleton instance.</summary>
   public static NullLeaseNotificationBus Instance { get; } = new();

   /// <inheritdoc />
   public ValueTask PublishReleasedAsync(LeaseResource resource, CancellationToken ct = default)
      => ValueTask.CompletedTask;

   /// <inheritdoc />
   public ValueTask<bool> WaitForReleaseAsync(LeaseResource resource, TimeSpan timeout, CancellationToken ct = default)
      => ValueTask.FromResult(false);

   /// <inheritdoc />
   public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
