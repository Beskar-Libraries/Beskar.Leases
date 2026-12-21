using Beskar.Leases.Contracts.Interfaces;

namespace Beskar.Leases.Execution;

internal sealed class LeaseObserverSubscription : IDisposable
{
   private readonly Action<ILeaseObserver> _unsubscribe;
   private readonly ILeaseObserver _observer;
   private int _disposed;

   public LeaseObserverSubscription(ILeaseObserver observer, Action<ILeaseObserver> unsubscribe)
   {
      _observer = observer;
      _unsubscribe = unsubscribe;
   }

   public void Dispose()
   {
      if (Interlocked.Exchange(ref _disposed, 1) == 0)
      {
         _unsubscribe(_observer);
      }
   }
}
