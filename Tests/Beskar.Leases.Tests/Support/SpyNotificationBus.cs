using System.Collections.Concurrent;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Tests.Support;

internal sealed class SpyNotificationBus : ILeaseNotificationBus
{
   private readonly ConcurrentDictionary<LeaseResource, TaskCompletionSource<bool>> _waiters = new();
   private int _publishedCount;
   private int _disposedCount;

   public int PublishedCount => Volatile.Read(ref _publishedCount);

   public int DisposedCount => Volatile.Read(ref _disposedCount);

   public ValueTask PublishReleasedAsync(LeaseResource resource, CancellationToken ct = default)
   {
      Interlocked.Increment(ref _publishedCount);

      if (_waiters.TryRemove(resource, out var tcs))
      {
         tcs.TrySetResult(true);
      }

      return ValueTask.CompletedTask;
   }

   public async ValueTask<bool> WaitForReleaseAsync(LeaseResource resource, TimeSpan timeout, CancellationToken ct = default)
   {
      var tcs = _waiters.GetOrAdd(resource, static _ => new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));

      try
      {
         return await tcs.Task.WaitAsync(timeout, ct).ConfigureAwait(false);
      }
      catch (TimeoutException)
      {
         return false;
      }
   }

   public ValueTask DisposeAsync()
   {
      Interlocked.Increment(ref _disposedCount);
      return ValueTask.CompletedTask;
   }
}
