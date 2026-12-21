namespace Beskar.Leases.Contracts.Models;

/// <summary>
/// Configuration options for <see cref="Interfaces.ILeaderElection"/> runners.
/// </summary>
public sealed class LeaderElectionOptions
{
   /// <summary>Gets or sets the leader lease TTL. Defaults to 15 seconds.</summary>
   public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromSeconds(15);

   /// <summary>Gets or sets the standby retry delay when another node currently leads. Defaults to 500 ms.</summary>
   public TimeSpan RetryInterval { get; set; } = TimeSpan.FromMilliseconds(500);

   /// <summary>Gets or sets optional node metadata published into the leader lease record.</summary>
   public string? Metadata { get; set; }
}
