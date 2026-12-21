using System;
using System.Collections.Generic;
using Microsoft.CodeAnalysis;

namespace Beskar.Leases.Generator;

public sealed partial class LeasesGenerator
{
   internal const string NotPartialDiagnosticId = "BSKLSE001";
   internal const string InvalidNameDiagnosticId = "BSKLSE002";
   internal const string DuplicateMemberDiagnosticId = "BSKLSE003";
   internal const string InvalidConcurrencyDiagnosticId = "BSKLSE004";
   internal const string InvalidDurationDiagnosticId = "BSKLSE005";

   private static readonly DiagnosticDescriptor NotPartialRule = new(
      NotPartialDiagnosticId,
      "Lease catalog class must be partial",
      "Class '{0}' annotated with [LeaseCatalog] (and any enclosing types) must be declared partial",
      "Beskar.Leases",
      DiagnosticSeverity.Error,
      isEnabledByDefault: true);

   private static readonly DiagnosticDescriptor InvalidNameRule = new(
      InvalidNameDiagnosticId,
      "Invalid lease member name",
      "Lease name '{0}' on '{1}' is not a valid C# identifier",
      "Beskar.Leases",
      DiagnosticSeverity.Error,
      isEnabledByDefault: true);

   private static readonly DiagnosticDescriptor DuplicateMemberRule = new(
      DuplicateMemberDiagnosticId,
      "Duplicate lease member name",
      "Lease catalog '{0}' declares duplicate lease member '{1}'",
      "Beskar.Leases",
      DiagnosticSeverity.Error,
      isEnabledByDefault: true);

   private static readonly DiagnosticDescriptor InvalidConcurrencyRule = new(
      InvalidConcurrencyDiagnosticId,
      "Invalid semaphore max concurrency",
      "Semaphore lease '{0}' on '{1}' must specify MaxConcurrency >= 1",
      "Beskar.Leases",
      DiagnosticSeverity.Error,
      isEnabledByDefault: true);

   private static readonly DiagnosticDescriptor InvalidDurationRule = new(
      InvalidDurationDiagnosticId,
      "Invalid lease duration or timeout",
      "Lease '{0}' on '{1}' specifies an invalid negative or non-positive duration value for '{2}'",
      "Beskar.Leases",
      DiagnosticSeverity.Error,
      isEnabledByDefault: true);

   private static readonly Dictionary<string, DiagnosticDescriptor> DiagnosticDescriptors = new(StringComparer.Ordinal)
   {
      [NotPartialDiagnosticId] = NotPartialRule,
      [InvalidNameDiagnosticId] = InvalidNameRule,
      [DuplicateMemberDiagnosticId] = DuplicateMemberRule,
      [InvalidConcurrencyDiagnosticId] = InvalidConcurrencyRule,
      [InvalidDurationDiagnosticId] = InvalidDurationRule
   };
}
