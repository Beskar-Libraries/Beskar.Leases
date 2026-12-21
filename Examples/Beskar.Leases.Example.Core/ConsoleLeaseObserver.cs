using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Example.Core;

internal sealed class ConsoleLeaseObserver : ILeaseObserver
{
   private int _eventCount;

   public int EventCount => Volatile.Read(ref _eventCount);

   public void OnEvent(in LeaseEvent leaseEvent)
   {
      Interlocked.Increment(ref _eventCount);
   }
}
