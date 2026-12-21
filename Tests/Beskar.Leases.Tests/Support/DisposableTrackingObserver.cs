using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Tests.Support;

internal sealed class DisposableTrackingObserver : ILeaseObserver, IAsyncDisposable
{
   private int _disposedCount;
   private int _eventCount;

   public int DisposedCount => Volatile.Read(ref _disposedCount);

   public int EventCount => Volatile.Read(ref _eventCount);

   public void OnEvent(in LeaseEvent leaseEvent)
      => Interlocked.Increment(ref _eventCount);

   public ValueTask DisposeAsync()
   {
      Interlocked.Increment(ref _disposedCount);
      return ValueTask.CompletedTask;
   }
}
