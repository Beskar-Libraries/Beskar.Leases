namespace Beskar.Leases.Mqtt;

internal sealed class MqttReleaseWaiterEntry
{
   public TaskCompletionSource<bool> Signal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
   public int ActiveWaiters;
}
