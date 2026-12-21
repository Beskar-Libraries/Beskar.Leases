using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Tests.Support;

internal sealed class FailingNotificationBus : ILeaseNotificationBus
{
   private int _waitCalls;

   public bool ThrowOnWait { get; set; }

   public int WaitCalls => Volatile.Read(ref _waitCalls);

   public ValueTask PublishReleasedAsync(LeaseResource resource, CancellationToken ct = default)
      => ValueTask.CompletedTask;

   public ValueTask<bool> WaitForReleaseAsync(LeaseResource resource, TimeSpan timeout, CancellationToken ct = default)
   {
      Interlocked.Increment(ref _waitCalls);

      if (ThrowOnWait)
      {
         throw new InvalidOperationException("Simulated broker disconnect.");
      }

      return ValueTask.FromResult(false);
   }

   public ValueTask DisposeAsync()
      => ValueTask.CompletedTask;
}
