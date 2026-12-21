using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Optional capability implemented by stores supporting event-driven, zero-polling notifications
/// when a lease holder releases, downgrades, or expires on a contended resource.
/// </summary>
public interface IWaitableLeaseStore : ILeaseStore
{
   /// <summary>
   /// Waits without polling until a holder releases on <paramref name="resource"/> or <paramref name="timeout"/> elapses.
   /// Passing <paramref name="requestedMode"/> enables writer-preference fairness so waiting writers do not starve behind continuous readers.
   /// </summary>
   public ValueTask<bool> WaitForReleaseAsync(
      LeaseResource resource,
      TimeSpan timeout,
      LeaseMode requestedMode = LeaseMode.Exclusive,
      CancellationToken ct = default);
}
