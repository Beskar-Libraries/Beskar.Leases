using Beskar.Leases.Contracts.Attributes;

namespace Beskar.Leases.Generator.Tests.Fixtures;

public partial class NestedCatalogHost
{
   [LeaseCatalog(Prefix = "nested")]
   [GlobalLease("SyncJob", TtlSeconds = 10)]
   [KeyedLease("Document")]
   public static partial class InnerLeases;
}
