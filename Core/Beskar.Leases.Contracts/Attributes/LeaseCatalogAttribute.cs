namespace Beskar.Leases.Contracts.Attributes;

/// <summary>
/// Marks a partial static class for compile-time strongly-typed <see cref="Primitives.LeaseDescriptor"/>
/// and leader election factory generation, eliminating magic lock strings and runtime reflection.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class LeaseCatalogAttribute : Attribute
{
   /// <summary>Gets or sets the optional logical namespace prefix applied to generated lease scopes.</summary>
   public string? Prefix { get; set; }
}
