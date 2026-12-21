namespace Beskar.Leases.Contracts.Attributes;

/// <summary>
/// Declares a tenant-scoped lease factory on a <see cref="LeaseCatalogAttribute"/> class.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = true)]
public sealed class TenantLeaseAttribute : Attribute
{
   /// <summary>Initializes a new <see cref="TenantLeaseAttribute"/>.</summary>
   public TenantLeaseAttribute(string name)
   {
      Name = name;
   }

   /// <summary>Gets the generated method name and resource suffix within the tenant scope.</summary>
   public string Name { get; }

   /// <summary>Gets or sets the optional default TTL in seconds (0 uses manager default).</summary>
   public int TtlSeconds { get; set; }

   /// <summary>Gets or sets the optional default acquisition wait timeout in seconds (0 uses manager default).</summary>
   public int AcquireTimeoutSeconds { get; set; }
}
