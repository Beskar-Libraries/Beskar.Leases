namespace Beskar.Leases.Contracts.Attributes;

/// <summary>
/// Declares a strongly-typed cluster leader election factory on a <see cref="LeaseCatalogAttribute"/> class.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = true)]
public sealed class LeaderElectionLeaseAttribute : Attribute
{
   /// <summary>Initializes a new <see cref="LeaderElectionLeaseAttribute"/>.</summary>
   public LeaderElectionLeaseAttribute(string name)
   {
      Name = name;
   }

   /// <summary>Gets the generated election name.</summary>
   public string Name { get; }

   /// <summary>Gets or sets the leader lease duration in seconds. Defaults to 15 seconds.</summary>
   public int LeaseDurationSeconds { get; set; } = 15;

   /// <summary>Gets or sets the standby retry interval in milliseconds. Defaults to 500 ms.</summary>
   public int RetryIntervalMilliseconds { get; set; } = 500;
}
