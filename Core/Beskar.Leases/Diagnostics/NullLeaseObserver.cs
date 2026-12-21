using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Diagnostics;

/// <summary>
/// No-op <see cref="ILeaseObserver"/> singleton.
/// </summary>
public sealed class NullLeaseObserver : ILeaseObserver
{
   /// <summary>Gets the shared singleton instance.</summary>
   public static NullLeaseObserver Instance { get; } = new();

   /// <inheritdoc />
   public void OnEvent(in LeaseEvent leaseEvent)
   {
   }
}
