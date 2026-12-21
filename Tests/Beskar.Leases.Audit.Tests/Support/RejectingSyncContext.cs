namespace Beskar.Leases.Audit.Tests.Support;

internal sealed class RejectingSyncContext : SynchronizationContext
{
   public override void Post(SendOrPostCallback d, object? state)
      => throw new InvalidOperationException("Unexpected continuation posted to caller SynchronizationContext.");

   public override void Send(SendOrPostCallback d, object? state)
      => throw new InvalidOperationException("Unexpected synchronous callback sent to caller SynchronizationContext.");
}
