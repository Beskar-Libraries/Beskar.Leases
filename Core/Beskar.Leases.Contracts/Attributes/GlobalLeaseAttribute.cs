namespace Beskar.Leases.Contracts.Attributes;

/// <summary>
/// Declares a cluster-wide global singleton lease on a <see cref="LeaseCatalogAttribute"/> class.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = true)]
public sealed class GlobalLeaseAttribute : Attribute
{
   /// <summary>Initializes a new <see cref="GlobalLeaseAttribute"/>.</summary>
   public GlobalLeaseAttribute(string name)
   {
      Name = name;
   }

   /// <summary>Gets the generated property name and global lock key.</summary>
   public string Name { get; }

   /// <summary>Gets or sets the optional default TTL in seconds (0 uses manager default).</summary>
   public int TtlSeconds { get; set; }

   /// <summary>Gets or sets the optional default acquisition wait timeout in seconds (0 uses manager default).</summary>
   public int AcquireTimeoutSeconds { get; set; }
}
