using Beskar.Leases.Contracts.Attributes;
using Beskar.Leases.Execution;
using Beskar.Memory.Results;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Generator.Tests;

public sealed class LeasesGeneratorHardeningTests
{
   [Test]
   [Arguments("class")]
   [Arguments("namespace")]
   [Arguments("int")]
   [Arguments("return")]
   [Arguments("void")]
   [Arguments("static")]
   public async Task GeneratorRejectsCSharpReservedKeywordsAsLeaseNames(string keyword)
   {
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace KeywordCases;

         [LeaseCatalog]
         [GlobalLease("{{keyword}}")]
         public static partial class BadKeywords;
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var runResult = CSharpGeneratorDriver.Create(new LeasesGenerator()).RunGenerators(compilation).GetRunResult();

      await Assert.That(runResult.Diagnostics.Any(d => d.Id == "BSKLSE002" && d.Severity == DiagnosticSeverity.Error)).IsTrue();
      await Assert.That(runResult.GeneratedTrees.Length).IsEqualTo(0);
   }

   [Test]
   [Arguments("[LeaseCatalog] [GlobalLease(\"RegisteredLeases\")] public static partial class Collide;")]
   [Arguments("[LeaseCatalog] [GlobalLease(\"Collide\")] public static partial class Collide;")]
   [Arguments("[LeaseCatalog] [TableLease(\"Orders\")] [GlobalLease(\"OrdersRow\")] public static partial class Collide;")]
   [Arguments("[LeaseCatalog] [GlobalLease(\"OrdersRow\")] [TableLease(\"Orders\")] public static partial class Collide;")]
   [Arguments("[LeaseCatalog] [LeaderElectionLease(\"Lead\")] [GlobalLease(\"LeadLease\")] public static partial class Collide;")]
   [Arguments("[LeaseCatalog] [LeaderElectionLease(\"Lead\")] [GlobalLease(\"CreateLeadElection\")] public static partial class Collide;")]
   public async Task GeneratorRejectsAllGeneratedMemberNameCollisions(string declaration)
   {
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace CollisionCases;

         {{declaration}}
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var runResult = CSharpGeneratorDriver.Create(new LeasesGenerator()).RunGenerators(compilation).GetRunResult();

      await Assert.That(runResult.Diagnostics.Any(d => d.Id == "BSKLSE003" && d.Severity == DiagnosticSeverity.Error)).IsTrue();
      await Assert.That(runResult.GeneratedTrees.Length).IsEqualTo(0);
   }

   [Test]
   [Arguments("[LeaseCatalog(Prefix = \"bad:prefix\")] [GlobalLease(\"Job\")] public static partial class BadSeg;")]
   [Arguments("[LeaseCatalog(Prefix = \"line1\\nline2\")] [GlobalLease(\"Job\")] public static partial class BadSeg;")]
   [Arguments("[LeaseCatalog] [TableLease(\"Orders\", Schema = \"bad:schema\")] public static partial class BadSeg;")]
   [Arguments("[LeaseCatalog] [TableLease(\"Orders\", Table = \"bad\\rtable\")] public static partial class BadSeg;")]
   [Arguments("[LeaseCatalog] [PartitionLease(\"Events\", Stream = \"bad\\0stream\")] public static partial class BadSeg;")]
   public async Task GeneratorRejectsInvalidResourceSegmentsAtCompileTime(string declaration)
   {
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace InvalidSegmentCases;

         {{declaration}}
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var runResult = CSharpGeneratorDriver.Create(new LeasesGenerator()).RunGenerators(compilation).GetRunResult();

      await Assert.That(runResult.Diagnostics.Any(d => d.Id == "BSKLSE006" && d.Severity == DiagnosticSeverity.Error)).IsTrue();
      await Assert.That(runResult.GeneratedTrees.Length).IsEqualTo(0);
   }

   [Test]
   public async Task GeneratorRejectsOverlengthResourcePrefixAtCompileTime()
   {
      var longPrefix = new string('p', 260);
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace OverlengthCases;

         [LeaseCatalog(Prefix = "{{longPrefix}}")]
         [GlobalLease("Job")]
         public static partial class TooLongPrefix;
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var runResult = CSharpGeneratorDriver.Create(new LeasesGenerator()).RunGenerators(compilation).GetRunResult();

      await Assert.That(runResult.Diagnostics.Any(d => d.Id == "BSKLSE006" && d.Severity == DiagnosticSeverity.Error)).IsTrue();
      await Assert.That(runResult.GeneratedTrees.Length).IsEqualTo(0);
   }

   [Test]
   [Arguments("[LeaseCatalog] [GlobalLease(\"Job\")] file static partial class LocalCatalog;")]
   [Arguments("file partial class LocalHost { [LeaseCatalog] [GlobalLease(\"Job\")] public static partial class Inner; }")]
   public async Task GeneratorDiagnosesFileLocalCatalogsAndEnclosingTypesCleanly(string declaration)
   {
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace FileLocalCases;

         {{declaration}}
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var runResult = CSharpGeneratorDriver.Create(new LeasesGenerator()).RunGenerators(compilation).GetRunResult();

      await Assert.That(runResult.Diagnostics.Any(d => d.Id == "BSKLSE007" && d.Severity == DiagnosticSeverity.Error)).IsTrue();
      await Assert.That(runResult.GeneratedTrees.Length).IsEqualTo(0);
   }

   [Test]
   public async Task GeneratorSupportsGenericCatalogsGenericContainersAndPartialInterfaceContainers()
   {
      var source = """
         using Beskar.Leases.Contracts.Attributes;

         namespace AdvancedContainers;

         [LeaseCatalog(Prefix = "plain")]
         [GlobalLease("Sync")]
         public static partial class SharedName;

         [LeaseCatalog(Prefix = "generic")]
         [GlobalLease("Sync")]
         public static partial class SharedName<T>;

         public partial class GenericOuter<TKey, TValue>
         {
            [LeaseCatalog(Prefix = "nested")]
            [KeyedLease("Entry")]
            public static partial class InnerCatalog;
         }

         public partial interface ILeaseHost
         {
            [LeaseCatalog(Prefix = "iface")]
            [GlobalLease("Bootstrap")]
            public static partial class Leases;
         }
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var driver = CSharpGeneratorDriver.Create(new LeasesGenerator());
      driver.RunGeneratorsAndUpdateCompilation(compilation, out var updatedCompilation, out var genDiagnostics);

      var compileDiagnostics = updatedCompilation.GetDiagnostics()
         .Where(static d => d.Severity >= DiagnosticSeverity.Warning)
         .ToList();

      await Assert.That(genDiagnostics.Length).IsEqualTo(0);
      await Assert.That(compileDiagnostics.Count).IsEqualTo(0);
      await Assert.That(updatedCompilation.SyntaxTrees.Count()).IsEqualTo(5);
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
         "LeasesGeneratorHardeningAssembly",
         trees,
         references,
         new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
   }
}
