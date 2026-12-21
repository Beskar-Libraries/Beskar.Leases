namespace Beskar.Leases.Storage;

/// <summary>
/// Configuration options for <see cref="InMemoryLeaseStore"/>.
/// </summary>
public sealed class InMemoryLeaseStoreOptions
{
   /// <summary>Gets or sets the desired shard count (rounded up to a power of two). Defaults to twice the CPU count, clamped to [4, 64].</summary>
   public int ShardCount { get; set; } = Math.Clamp(Environment.ProcessorCount * 2, 4, 64);

   /// <summary>
   /// Gets or sets the optional maximum number of distinct tracked resources across all shards to bound memory growth.
   /// Zero (default) leaves tracking unbounded.
   /// </summary>
   public int MaxTrackedResources { get; set; }
}
