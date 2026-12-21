using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Tests.Support;

internal sealed class FaultyLeaseObserver : ILeaseObserver
{
   public int Invocations => Volatile.Read(ref _invocations);

   private int _invocations;

   public void OnEvent(in LeaseEvent leaseEvent)
   {
      Interlocked.Increment(ref _invocations);
      throw new InvalidOperationException("Simulated observer failure.");
   }
}
