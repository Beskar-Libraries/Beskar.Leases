using Beskar.Leases.Generator.Helpers;

namespace Beskar.Leases.Generator.Models;

internal readonly record struct LeaseCatalogSpec(
   string NamespaceName,
   SequenceArray<ContainingTypeSpec> ContainingTypes,
   string TypeName,
   string HintName,
   string DeclarationPrefix,
   string Prefix,
   SequenceArray<LeaseEntrySpec> Entries);
