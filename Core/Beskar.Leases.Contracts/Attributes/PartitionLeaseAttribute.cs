namespace Beskar.Leases.Contracts.Attributes;

/// <summary>
/// Declares a partition-scoped lease factory (<c>int</c> partition ID) on a <see cref="LeaseCatalogAttribute"/> class.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = true)]
public sealed class PartitionLeaseAttribute : Attribute
{
   /// <summary>Initializes a new <see cref="PartitionLeaseAttribute"/>.</summary>
   public PartitionLeaseAttribute(string name)
   {
      Name = name;
   }

   /// <summary>Gets the generated method name.</summary>
   public string Name { get; }

   /// <summary>Gets or sets the logical stream or shard group name. Defaults to <see cref="Name"/> when omitted.</summary>
   public string? Stream { get; set; }

   /// <summary>Gets or sets the optional default TTL in seconds (0 uses manager default).</summary>
   public int TtlSeconds { get; set; }

   /// <summary>Gets or sets the optional default acquisition wait timeout in seconds (0 uses manager default).</summary>
   public int AcquireTimeoutSeconds { get; set; }
}
