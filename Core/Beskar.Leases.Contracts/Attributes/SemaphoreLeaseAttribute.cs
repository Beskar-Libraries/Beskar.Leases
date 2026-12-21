namespace Beskar.Leases.Contracts.Attributes;

/// <summary>
/// Declares a cluster-wide distributed counting semaphore on a <see cref="LeaseCatalogAttribute"/> class.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = true)]
public sealed class SemaphoreLeaseAttribute : Attribute
{
   /// <summary>Initializes a new <see cref="SemaphoreLeaseAttribute"/>.</summary>
   public SemaphoreLeaseAttribute(string name, int maxConcurrency)
   {
      Name = name;
      MaxConcurrency = maxConcurrency;
   }

   /// <summary>Gets the generated member name and semaphore key.</summary>
   public string Name { get; }

   /// <summary>Gets the maximum number of concurrent permit holders allowed cluster-wide.</summary>
   public int MaxConcurrency { get; }

   /// <summary>Gets or sets the optional default TTL in seconds (0 uses manager default).</summary>
   public int TtlSeconds { get; set; }

   /// <summary>Gets or sets the optional default acquisition wait timeout in seconds (0 uses manager default).</summary>
   public int AcquireTimeoutSeconds { get; set; }
}
