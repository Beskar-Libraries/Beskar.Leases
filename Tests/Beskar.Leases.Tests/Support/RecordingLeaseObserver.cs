using System.Collections.Concurrent;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Tests.Support;

internal sealed class RecordingLeaseObserver : ILeaseObserver
{
   private readonly ConcurrentQueue<LeaseEvent> _events = new();

   public IReadOnlyList<LeaseEvent> Events => _events.ToArray();

   public int CountKind(LeaseEventKind kind)
   {
      var count = 0;

      foreach (var item in _events)
      {
         if (item.Kind == kind)
         {
            count++;
         }
      }

      return count;
   }

   public void OnEvent(in LeaseEvent leaseEvent)
      => _events.Enqueue(leaseEvent);
}
