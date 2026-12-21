using Beskar.Leases.Contracts.Attributes;
using Beskar.Leases.Execution;
using Beskar.Memory.Results;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Generator.Tests;

public sealed class LeasesGeneratorCombinatorialTests
{
   [Test]
   [MatrixDataSource]
   public async Task EveryLeaseAttributeKindEmitsValidCodeWithGeneratedCodeStampAndThreeSpaceIndentation(
      [Matrix("GlobalLease(\"Entry\")", "KeyedLease(\"Entry\")", "TableLease(\"Entry\")", "SemaphoreLease(\"Entry\", 4)", "TenantLease(\"Entry\")", "PartitionLease(\"Entry\")", "LeaderElectionLease(\"Entry\")")] string leaseAttr,
      [Matrix(null, "", "svc", "eu.prod")] string? prefix,
      [Matrix("public static partial class", "internal static partial class", "public sealed partial class")] string classModifier)
   {
      var prefixPart = prefix is null ? string.Empty : $"(Prefix = \"{prefix}\")";
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace ComboTests;

         [LeaseCatalog{{prefixPart}}]
         [{{leaseAttr}}]
         {{classModifier}} ComboCatalog;
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var driver = CSharpGeneratorDriver.Create(new LeasesGenerator());
      driver.RunGeneratorsAndUpdateCompilation(compilation, out var updatedCompilation, out var genDiagnostics);

      var compileDiagnostics = updatedCompilation.GetDiagnostics()
         .Where(static d => d.Severity >= DiagnosticSeverity.Warning)
         .ToList();

      var generated = driver.RunGenerators(compilation).GetRunResult().Results[0].GeneratedSources[0].SourceText.ToString();

      await Assert.That(genDiagnostics.Length).IsEqualTo(0);
      await Assert.That(compileDiagnostics.Count).IsEqualTo(0);
      await Assert.That(generated).Contains("[GeneratedCode(\"Beskar.Leases.Generator\", \"11.0.0\")]");
      await Assert.That(generated).Contains("   public static IReadOnlyList<string> RegisteredLeases");
      await Assert.That(generated.Contains('\t')).IsFalse();
      await Assert.That(generated.Contains("    public", StringComparison.Ordinal)).IsFalse();
   }

   [Test]
   [Arguments("public partial class Outer { public partial class Middle { [LeaseCatalog] [GlobalLease(\"X\")] public static partial class Inner; } }")]
   [Arguments("internal partial struct Outer { public partial record Middle { [LeaseCatalog] [KeyedLease(\"X\")] public static partial class Inner; } }")]
   [Arguments("public readonly partial struct Outer { [LeaseCatalog] [TableLease(\"X\")] public static partial class Inner; }")]
   [Arguments("public abstract partial class Outer { [LeaseCatalog] [SemaphoreLease(\"X\", 2)] public static partial class Inner; }")]
   [Arguments("public sealed partial record Outer { [LeaseCatalog] [TenantLease(\"X\")] public static partial class Inner; }")]
   [Arguments("public readonly partial record struct Outer { [LeaseCatalog] [PartitionLease(\"X\")] public static partial class Inner; }")]
   [Arguments("public partial record struct Outer { [LeaseCatalog] [LeaderElectionLease(\"X\")] public static partial class Inner; }")]
   public async Task NestedCatalogsInsideAllCSharpEnclosingTypeKindsCompileCleanly(string nestedDeclaration)
   {
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace NestedMatrix;

         {{nestedDeclaration}}
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var driver = CSharpGeneratorDriver.Create(new LeasesGenerator());
      driver.RunGeneratorsAndUpdateCompilation(compilation, out var updatedCompilation, out var genDiagnostics);

      var compileDiagnostics = updatedCompilation.GetDiagnostics()
         .Where(static d => d.Severity >= DiagnosticSeverity.Warning)
         .ToList();

      await Assert.That(genDiagnostics.Length).IsEqualTo(0);
      await Assert.That(compileDiagnostics.Count).IsEqualTo(0);
   }

   private static CSharpCompilation CreateCompilation(IEnumerable<SyntaxTree> trees)
   {
      var runtimeDir = Path.GetDirectoryName(typeof(object).Assembly.Location)!;
      var references = new List<MetadataReference>
      {
         MetadataReference.CreateFromFile(typeof(object).Assembly.Location),
         MetadataReference.CreateFromFile(typeof(LeaseCatalogAttribute).Assembly.Location),
         MetadataReference.CreateFromFile(typeof(LeaseManager).Assembly.Location),
         MetadataReference.CreateFromFile(typeof(Result<int, int>).Assembly.Location),
         MetadataReference.CreateFromFile(typeof(Enumerable).Assembly.Location)
      };

      string[] runtimeAssemblies =
      [
         "System.Runtime.dll",
         "System.Collections.dll",
         "System.Threading.Tasks.dll",
         "netstandard.dll"
      ];

      for (var i = 0; i < runtimeAssemblies.Length; i++)
      {
         var path = Path.Combine(runtimeDir, runtimeAssemblies[i]);

         if (File.Exists(path))
         {
            references.Add(MetadataReference.CreateFromFile(path));
         }
      }

      return CSharpCompilation.Create(
         "LeasesGeneratorComboAssembly",
         trees,
         references,
         new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
   }
}
