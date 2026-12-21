namespace Beskar.Leases.Contracts.Attributes;

/// <summary>
/// Declares a database table-level lease (supporting shared read, exclusive write, and row-level overloads)
/// on a <see cref="LeaseCatalogAttribute"/> class.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = true)]
public sealed class TableLeaseAttribute : Attribute
{
   /// <summary>Initializes a new <see cref="TableLeaseAttribute"/>.</summary>
   public TableLeaseAttribute(string name)
   {
      Name = name;
   }

   /// <summary>Gets the generated member name.</summary>
   public string Name { get; }

   /// <summary>Gets or sets the database schema name. Defaults to <c>public</c>.</summary>
   public string Schema { get; set; } = "public";

   /// <summary>Gets or sets the database table name. Defaults to <see cref="Name"/> when omitted.</summary>
   public string? Table { get; set; }

   /// <summary>Gets or sets the optional default TTL in seconds (0 uses manager default).</summary>
   public int TtlSeconds { get; set; }

   /// <summary>Gets or sets the optional default acquisition wait timeout in seconds (0 uses manager default).</summary>
   public int AcquireTimeoutSeconds { get; set; }
}
