namespace Beskar.Leases.Contracts.Attributes;

/// <summary>
/// Declares a strongly-typed entity/identifier lease factory (<c>string</c>, <c>Guid</c>, <c>long</c>, <c>int</c>)
/// on a <see cref="LeaseCatalogAttribute"/> class.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = true)]
public sealed class KeyedLeaseAttribute : Attribute
{
   /// <summary>Initializes a new <see cref="KeyedLeaseAttribute"/>.</summary>
   public KeyedLeaseAttribute(string name)
   {
      Name = name;
   }

   /// <summary>Gets the generated method name and entity scope segment.</summary>
   public string Name { get; }

   /// <summary>Gets or sets the optional default TTL in seconds (0 uses manager default).</summary>
   public int TtlSeconds { get; set; }

   /// <summary>Gets or sets the optional default acquisition wait timeout in seconds (0 uses manager default).</summary>
   public int AcquireTimeoutSeconds { get; set; }
}
