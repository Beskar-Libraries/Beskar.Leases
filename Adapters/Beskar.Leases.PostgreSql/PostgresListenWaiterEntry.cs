namespace Beskar.Leases.PostgreSql;

internal sealed class PostgresListenWaiterEntry
{
   public TaskCompletionSource<bool> Signal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
   public int ActiveWaiters;
}
