using System;
using Beskar.Leases.Generator.Models;
using Microsoft.CodeAnalysis;

namespace Beskar.Leases.Generator;

public sealed partial class LeasesGenerator
{
   internal const string LeaseCatalogAttributeFullName = "Beskar.Leases.Contracts.Attributes.LeaseCatalogAttribute";

   private static bool TryGetLeaseEntryKind(INamedTypeSymbol? symbol, out LeaseEntryKind kind)
   {
      if (symbol is null || !IsLeaseAttributeNamespace(symbol.ContainingNamespace))
      {
         kind = default;
         return false;
      }

      switch (symbol.Name)
      {
         case "GlobalLeaseAttribute":
            kind = LeaseEntryKind.Global;
            return true;

         case "KeyedLeaseAttribute":
            kind = LeaseEntryKind.Keyed;
            return true;

         case "TableLeaseAttribute":
            kind = LeaseEntryKind.Table;
            return true;

         case "SemaphoreLeaseAttribute":
            kind = LeaseEntryKind.Semaphore;
            return true;

         case "TenantLeaseAttribute":
            kind = LeaseEntryKind.Tenant;
            return true;

         case "PartitionLeaseAttribute":
            kind = LeaseEntryKind.Partition;
            return true;

         case "LeaderElectionLeaseAttribute":
            kind = LeaseEntryKind.LeaderElection;
            return true;

         default:
            kind = default;
            return false;
      }
   }

   private static bool IsLeaseAttributeNamespace(INamespaceSymbol? ns)
   {
      if (ns is null || ns.IsGlobalNamespace || !string.Equals(ns.Name, "Attributes", StringComparison.Ordinal))
      {
         return false;
      }

      var contracts = ns.ContainingNamespace;

      if (contracts is null || contracts.IsGlobalNamespace || !string.Equals(contracts.Name, "Contracts", StringComparison.Ordinal))
      {
         return false;
      }

      var leases = contracts.ContainingNamespace;

      if (leases is null || leases.IsGlobalNamespace || !string.Equals(leases.Name, "Leases", StringComparison.Ordinal))
      {
         return false;
      }

      var beskar = leases.ContainingNamespace;

      if (beskar is null || beskar.IsGlobalNamespace || !string.Equals(beskar.Name, "Beskar", StringComparison.Ordinal))
      {
         return false;
      }

      return beskar.ContainingNamespace is { IsGlobalNamespace: true };
   }
}
