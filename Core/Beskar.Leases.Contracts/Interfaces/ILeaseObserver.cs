using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Pluggable observer notified of lease acquisitions, contentions, renewals, upgrades, downgrades,
/// releases, revocations, losses, and leader elections.
/// </summary>
public interface ILeaseObserver
{
   /// <summary>Receives a structured lifecycle event from the lease manager.</summary>
   public void OnEvent(in LeaseEvent leaseEvent);
}
