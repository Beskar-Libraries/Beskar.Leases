using Beskar.Memory.Code.EnumGenerator.Attributes;

namespace Beskar.Leases.Contracts.Enums;

/// <summary>
/// Logical scope category of a <see cref="Primitives.LeaseResource"/>.
/// </summary>
[FastEnum]
public enum LeaseResourceKind : byte
{
   /// <summary>Cluster-wide singleton or global named resource.</summary>
   Global = 1,

   /// <summary>Resource scoped to a specific domain entity type and identifier.</summary>
   Entity = 2,

   /// <summary>Resource scoped to a database schema and table.</summary>
   Table = 3,

   /// <summary>Resource scoped to a specific row within a database table.</summary>
   TableRow = 4,

   /// <summary>Resource scoped to a stream, topic, or shard partition.</summary>
   Partition = 5,

   /// <summary>Resource scoped to a tenant or team namespace.</summary>
   Tenant = 6,

   /// <summary>Application-defined custom scope and key.</summary>
   Custom = 7
}
