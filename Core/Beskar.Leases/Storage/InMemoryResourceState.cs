namespace Beskar.Leases.Storage;

internal sealed class InMemoryResourceState
{
   public ulong LastFencingToken;
   public int PendingWriters;

   public readonly List<InMemoryLeaseHolder> Holders = [];
   public TaskCompletionSource<bool>? ReleaseSignal;
}
