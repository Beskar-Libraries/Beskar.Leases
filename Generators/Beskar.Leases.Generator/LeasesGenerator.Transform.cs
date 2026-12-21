using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Text;
using System.Threading;
using Beskar.Leases.Generator.Helpers;
using Beskar.Leases.Generator.Models;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Beskar.Leases.Generator;

public sealed partial class LeasesGenerator
{
   private static MaybeSpec<LeaseCatalogSpec> Transform(
      GeneratorAttributeSyntaxContext context,
      CancellationToken ct)
   {
      ct.ThrowIfCancellationRequested();

      var diagnostics = new DiagnosticBuilder<LeaseCatalogSpec>();

      if (context.TargetSymbol is not INamedTypeSymbol typeSymbol || context.TargetNode is not ClassDeclarationSyntax classSyntax)
      {
         return diagnostics.BuildFailure();
      }

      if (!IsPartial(classSyntax))
      {
         diagnostics.Report(NotPartialDiagnosticId, classSyntax.Identifier.GetLocation(), typeSymbol.Name);
         return diagnostics.BuildFailure();
      }

      var containingTypes = CollectContainingTypes(typeSymbol, classSyntax, diagnostics);

      if (diagnostics.HasDiagnostics)
      {
         return diagnostics.BuildFailure();
      }

      var prefix = string.Empty;

      if (context.Attributes.Length > 0)
      {
         prefix = ReadNamedString(context.Attributes[0], "Prefix") ?? string.Empty;
      }

      var entries = ImmutableArray.CreateBuilder<LeaseEntrySpec>();
      var seenMembers = new HashSet<string>(StringComparer.Ordinal);
      var allAttributes = typeSymbol.GetAttributes();

      for (var i = 0; i < allAttributes.Length; i++)
      {
         ct.ThrowIfCancellationRequested();

         var attr = allAttributes[i];

         if (!TryGetLeaseEntryKind(attr.AttributeClass, out var kind))
         {
            continue;
         }

         var location = attr.ApplicationSyntaxReference?.GetSyntax(ct).GetLocation() ?? classSyntax.Identifier.GetLocation();
         AddEntry(attr, kind, prefix, typeSymbol.Name, location, seenMembers, entries, diagnostics);
      }

      if (diagnostics.HasDiagnostics)
      {
         return diagnostics.BuildFailure();
      }

      var namespaceName = typeSymbol.ContainingNamespace.IsGlobalNamespace
         ? string.Empty
         : typeSymbol.ContainingNamespace.ToDisplayString();

      var hintName = BuildHintName(namespaceName, containingTypes, typeSymbol.Name);
      var declarationPrefix = BuildDeclarationPrefix(typeSymbol);

      var spec = new LeaseCatalogSpec(
         namespaceName,
         containingTypes,
         typeSymbol.Name,
         hintName,
         declarationPrefix,
         prefix,
         new SequenceArray<LeaseEntrySpec>(entries.ToImmutable()));

      return diagnostics.BuildSuccess(spec);
   }

   private static SequenceArray<ContainingTypeSpec> CollectContainingTypes(
      INamedTypeSymbol typeSymbol,
      ClassDeclarationSyntax classSyntax,
      DiagnosticBuilder<LeaseCatalogSpec> diagnostics)
   {
      if (typeSymbol.ContainingType is null)
      {
         return SequenceArray<ContainingTypeSpec>.Empty;
      }

      var stack = new List<ContainingTypeSpec>();
      var currentSymbol = typeSymbol.ContainingType;
      var currentSyntax = classSyntax.Parent as TypeDeclarationSyntax;

      while (currentSymbol is not null)
      {
         if (currentSyntax is not null && !IsPartial(currentSyntax))
         {
            diagnostics.Report(NotPartialDiagnosticId, currentSyntax.Identifier.GetLocation(), currentSymbol.Name);
            return SequenceArray<ContainingTypeSpec>.Empty;
         }

         stack.Add(new ContainingTypeSpec(BuildDeclarationPrefix(currentSymbol), currentSymbol.Name));
         currentSymbol = currentSymbol.ContainingType;
         currentSyntax = currentSyntax?.Parent as TypeDeclarationSyntax;
      }

      var builder = ImmutableArray.CreateBuilder<ContainingTypeSpec>(stack.Count);

      for (var i = stack.Count - 1; i >= 0; i--)
      {
         builder.Add(stack[i]);
      }

      return new SequenceArray<ContainingTypeSpec>(builder.MoveToImmutable());
   }

   private static string BuildHintName(
      string namespaceName,
      SequenceArray<ContainingTypeSpec> containingTypes,
      string typeName)
   {
      var sb = new StringBuilder(64);

      if (!string.IsNullOrEmpty(namespaceName))
      {
         sb.Append(namespaceName);
         sb.Append('.');
      }

      for (var i = 0; i < containingTypes.Count; i++)
      {
         sb.Append(containingTypes[i].TypeName);
         sb.Append('.');
      }

      sb.Append(typeName);
      sb.Append(".LeaseCatalog.g.cs");
      return sb.ToString();
   }

   private static void AddEntry(
      AttributeData attr,
      LeaseEntryKind kind,
      string prefix,
      string catalogTypeName,
      Location? location,
      HashSet<string> seenMembers,
      ImmutableArray<LeaseEntrySpec>.Builder entries,
      DiagnosticBuilder<LeaseCatalogSpec> diagnostics)
   {
      var memberName = attr.ConstructorArguments.Length > 0 && attr.ConstructorArguments[0].Value is string s
         ? s
         : string.Empty;

      if (!SyntaxFacts.IsValidIdentifier(memberName))
      {
         diagnostics.Report(InvalidNameDiagnosticId, location, memberName, catalogTypeName);
         return;
      }

      if (!seenMembers.Add(memberName))
      {
         diagnostics.Report(DuplicateMemberDiagnosticId, location, catalogTypeName, memberName);
         return;
      }

      var ttlSeconds = ReadNamedInt(attr, "TtlSeconds");
      var timeoutSeconds = ReadNamedInt(attr, "AcquireTimeoutSeconds");
      var retryIntervalMs = 0;

      if (kind != LeaseEntryKind.LeaderElection)
      {
         if (ttlSeconds < 0)
         {
            diagnostics.Report(InvalidDurationDiagnosticId, location, memberName, catalogTypeName, "TtlSeconds");
            return;
         }

         if (timeoutSeconds < 0)
         {
            diagnostics.Report(InvalidDurationDiagnosticId, location, memberName, catalogTypeName, "AcquireTimeoutSeconds");
            return;
         }
      }

      var maxConcurrency = 1;
      var scopeOrSchema = string.Empty;
      var keyOrTable = string.Empty;

      switch (kind)
      {
         case LeaseEntryKind.Global:
            scopeOrSchema = "global";
            keyOrTable = string.IsNullOrEmpty(prefix) ? memberName : $"{prefix}:{memberName}";
            break;

         case LeaseEntryKind.Keyed:
            scopeOrSchema = string.IsNullOrEmpty(prefix) ? memberName : $"{prefix}.{memberName}";
            keyOrTable = string.Empty;
            break;

         case LeaseEntryKind.Table:
            scopeOrSchema = ReadNamedString(attr, "Schema") ?? "public";
            keyOrTable = ReadNamedString(attr, "Table") ?? memberName;
            break;

         case LeaseEntryKind.Semaphore:
            maxConcurrency = attr.ConstructorArguments.Length > 1 && attr.ConstructorArguments[1].Value is int mc ? mc : 0;

            if (maxConcurrency < 1)
            {
               diagnostics.Report(InvalidConcurrencyDiagnosticId, location, memberName, catalogTypeName);
               return;
            }

            scopeOrSchema = "global";
            keyOrTable = string.IsNullOrEmpty(prefix) ? memberName : $"{prefix}:{memberName}";
            break;

         case LeaseEntryKind.Tenant:
            scopeOrSchema = string.Empty;
            keyOrTable = string.IsNullOrEmpty(prefix) ? memberName : $"{prefix}:{memberName}";
            break;

         case LeaseEntryKind.Partition:
            var rawStream = ReadNamedString(attr, "Stream") ?? memberName;
            scopeOrSchema = string.IsNullOrEmpty(prefix) ? rawStream : $"{prefix}:{rawStream}";
            keyOrTable = string.Empty;
            break;

         case LeaseEntryKind.LeaderElection:
            ttlSeconds = ReadNamedInt(attr, "LeaseDurationSeconds", 15);
            retryIntervalMs = ReadNamedInt(attr, "RetryIntervalMilliseconds", 500);

            if (ttlSeconds <= 0)
            {
               diagnostics.Report(InvalidDurationDiagnosticId, location, memberName, catalogTypeName, "LeaseDurationSeconds");
               return;
            }

            if (retryIntervalMs <= 0)
            {
               diagnostics.Report(InvalidDurationDiagnosticId, location, memberName, catalogTypeName, "RetryIntervalMilliseconds");
               return;
            }

            scopeOrSchema = "global";
            keyOrTable = string.IsNullOrEmpty(prefix) ? $"leader:{memberName}" : $"{prefix}:leader:{memberName}";
            break;
      }

      entries.Add(new LeaseEntrySpec(kind, memberName, scopeOrSchema, keyOrTable, maxConcurrency, ttlSeconds, timeoutSeconds, retryIntervalMs));
   }

   private static bool IsPartial(TypeDeclarationSyntax syntax)
   {
      for (var i = 0; i < syntax.Modifiers.Count; i++)
      {
         if (syntax.Modifiers[i].IsKind(SyntaxKind.PartialKeyword))
         {
            return true;
         }
      }

      return false;
   }

   private static string BuildDeclarationPrefix(INamedTypeSymbol typeSymbol)
   {
      var sb = new StringBuilder(64);
      sb.Append(typeSymbol.DeclaredAccessibility switch
      {
         Accessibility.Public => "public ",
         Accessibility.Internal => "internal ",
         Accessibility.Private => "private ",
         Accessibility.Protected => "protected ",
         Accessibility.ProtectedOrInternal => "protected internal ",
         Accessibility.ProtectedAndInternal => "private protected ",
         _ => "internal "
      });

      if (typeSymbol.TypeKind == TypeKind.Struct)
      {
         if (typeSymbol.IsReadOnly)
         {
            sb.Append("readonly ");
         }

         sb.Append(typeSymbol.IsRecord ? "partial record struct" : "partial struct");
         return sb.ToString();
      }

      if (typeSymbol.IsStatic)
      {
         sb.Append("static ");
      }
      else if (typeSymbol.IsAbstract)
      {
         sb.Append("abstract ");
      }
      else if (typeSymbol.IsSealed)
      {
         sb.Append("sealed ");
      }

      sb.Append(typeSymbol.IsRecord ? "partial record" : "partial class");
      return sb.ToString();
   }

   private static string? ReadNamedString(AttributeData attr, string name)
   {
      for (var i = 0; i < attr.NamedArguments.Length; i++)
      {
         var named = attr.NamedArguments[i];

         if (string.Equals(named.Key, name, StringComparison.Ordinal) && named.Value.Value is string s && !string.IsNullOrWhiteSpace(s))
         {
            return s;
         }
      }

      return null;
   }

   private static int ReadNamedInt(AttributeData attr, string name, int defaultValue = 0)
   {
      for (var i = 0; i < attr.NamedArguments.Length; i++)
      {
         var named = attr.NamedArguments[i];

         if (string.Equals(named.Key, name, StringComparison.Ordinal) && named.Value.Value is int v)
         {
            return v;
         }
      }

      return defaultValue;
   }
}
