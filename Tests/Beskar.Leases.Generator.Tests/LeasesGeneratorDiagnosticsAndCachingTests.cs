using System.Collections;
using System.Reflection;
using Beskar.Leases.Contracts.Attributes;
using Beskar.Leases.Execution;
using Beskar.Memory.Results;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Generator.Tests;

public sealed class LeasesGeneratorDiagnosticsAndCachingTests
{
   [Test]
   [Arguments("BSKLSE001", "[LeaseCatalog] [GlobalLease(\"A\")] public static class NotPartial { }")]
   [Arguments("BSKLSE001", "[LeaseCatalog] [GlobalLease(\"A\")] internal sealed class NotPartialInstance { }")]
   [Arguments("BSKLSE001", "public class NonPartialOuter { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner { } }")]
   [Arguments("BSKLSE001", "public struct NonPartialOuterStruct { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner { } }")]
   [Arguments("BSKLSE001", "public record NonPartialOuterRecord { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner { } }")]
   [Arguments("BSKLSE001", "public class GrandParent { public partial class Parent { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner { } } }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [GlobalLease(\"\")] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [GlobalLease(\"   \")] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [GlobalLease(\"123StartsWithDigit\")] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [GlobalLease(\"has-hyphen\")] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [KeyedLease(\"has space\")] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [TableLease(\"bad.name\")] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [SemaphoreLease(\"bad/name\", 2)] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [TenantLease(\"bad:name\")] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [PartitionLease(\"bad$name\")] public static partial class Bad { }")]
   [Arguments("BSKLSE002", "[LeaseCatalog] [LeaderElectionLease(\"0Lead\")] public static partial class Bad { }")]
   [Arguments("BSKLSE003", "[LeaseCatalog] [GlobalLease(\"Dup\")] [GlobalLease(\"Dup\")] public static partial class Bad { }")]
   [Arguments("BSKLSE003", "[LeaseCatalog] [GlobalLease(\"Dup\")] [KeyedLease(\"Dup\")] public static partial class Bad { }")]
   [Arguments("BSKLSE003", "[LeaseCatalog] [TableLease(\"Dup\")] [TenantLease(\"Dup\")] public static partial class Bad { }")]
   [Arguments("BSKLSE003", "[LeaseCatalog] [SemaphoreLease(\"Dup\", 2)] [PartitionLease(\"Dup\")] public static partial class Bad { }")]
   [Arguments("BSKLSE004", "[LeaseCatalog] [SemaphoreLease(\"Sem\", 0)] public static partial class Bad { }")]
   [Arguments("BSKLSE004", "[LeaseCatalog] [SemaphoreLease(\"Sem\", -1)] public static partial class Bad { }")]
   [Arguments("BSKLSE004", "[LeaseCatalog] [SemaphoreLease(\"Sem\", -99)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [GlobalLease(\"A\", TtlSeconds = -1)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [GlobalLease(\"A\", AcquireTimeoutSeconds = -5)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [KeyedLease(\"A\", TtlSeconds = -1)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [KeyedLease(\"A\", AcquireTimeoutSeconds = -2)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [TableLease(\"A\", TtlSeconds = -1)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [SemaphoreLease(\"A\", 2, TtlSeconds = -1)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [TenantLease(\"A\", AcquireTimeoutSeconds = -1)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [PartitionLease(\"A\", TtlSeconds = -3)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [LeaderElectionLease(\"A\", LeaseDurationSeconds = 0)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [LeaderElectionLease(\"A\", LeaseDurationSeconds = -10)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [LeaderElectionLease(\"A\", RetryIntervalMilliseconds = 0)] public static partial class Bad { }")]
   [Arguments("BSKLSE005", "[LeaseCatalog] [LeaderElectionLease(\"A\", RetryIntervalMilliseconds = -50)] public static partial class Bad { }")]
   public async Task GeneratorEmitsExpectedDiagnosticAndSuppressesSourceForInvalidCatalog(
      string expectedId,
      string declaration)
   {
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace InvalidCases;

         {{declaration}}
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var driver = CSharpGeneratorDriver.Create(new LeasesGenerator());
      var runResult = driver.RunGenerators(compilation).GetRunResult();

      await Assert.That(runResult.Diagnostics.Any(d => d.Id == expectedId && d.Severity == DiagnosticSeverity.Error)).IsTrue();
      await Assert.That(runResult.GeneratedTrees.Length).IsEqualTo(0);
   }

   [Test]
   [Arguments("fileScopedStatic", "namespace Ns.A; [LeaseCatalog] [GlobalLease(\"Sync\")] public static partial class C;")]
   [Arguments("blockScopedInternal", "namespace Ns.B { [LeaseCatalog] [KeyedLease(\"Order\")] internal static partial class C { } }")]
   [Arguments("globalNamespace", "[LeaseCatalog(Prefix = \"root\")] [GlobalLease(\"Job\")] public static partial class GlobalCatalog;")]
   [Arguments("nonStaticSealed", "namespace Ns.C; [LeaseCatalog] [GlobalLease(\"Job\")] public sealed partial class C;")]
   [Arguments("emptyCatalog", "namespace Ns.D; [LeaseCatalog] public static partial class C;")]
   [Arguments("tableDefaultName", "namespace Ns.E; [LeaseCatalog] [TableLease(\"Users\")] public static partial class C;")]
   [Arguments("tableCustomSchema", "namespace Ns.F; [LeaseCatalog] [TableLease(\"Users\", Schema = \"auth\", Table = \"app_users\")] public static partial class C;")]
   [Arguments("partitionDefaultStream", "namespace Ns.G; [LeaseCatalog] [PartitionLease(\"Shard\")] public static partial class C;")]
   [Arguments("partitionCustomStream", "namespace Ns.H; [LeaseCatalog(Prefix = \"kafka\")] [PartitionLease(\"Shard\", Stream = \"events\")] public static partial class C;")]
   [Arguments("leaderElection", "namespace Ns.I; [LeaseCatalog] [LeaderElectionLease(\"Primary\", LeaseDurationSeconds = 20, RetryIntervalMilliseconds = 250)] public static partial class C;")]
   [Arguments("semaphoreOne", "namespace Ns.J; [LeaseCatalog] [SemaphoreLease(\"SinglePermit\", 1)] public static partial class C;")]
   [Arguments("nestedInStaticClass", "namespace Ns.K; public static partial class Host { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner; }")]
   [Arguments("nestedInStruct", "namespace Ns.L; public partial struct Host { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner; }")]
   [Arguments("nestedInRecord", "namespace Ns.M; public partial record Host { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner; }")]
   [Arguments("nestedInRecordStruct", "namespace Ns.N; public partial record struct Host { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner; }")]
   [Arguments("nestedThreeLevels", "namespace Ns.O; public partial class L1 { internal partial class L2 { public sealed partial class L3 { [LeaseCatalog] [GlobalLease(\"A\")] public static partial class Inner; } } }")]
   [Arguments("escapedPrefix", "namespace Ns.P; [LeaseCatalog(Prefix = \"a\\\\b\\\"c\")] [GlobalLease(\"A\")] public static partial class C;")]
   [Arguments("allSevenKinds", "namespace Ns.Q; [LeaseCatalog(Prefix = \"all\")] [GlobalLease(\"G\")] [KeyedLease(\"K\")] [TableLease(\"T\")] [SemaphoreLease(\"S\", 4)] [TenantLease(\"Tn\")] [PartitionLease(\"P\")] [LeaderElectionLease(\"L\")] public static partial class C;")]
   public async Task ValidCatalogDeclarationsCompileWithZeroWarningsAndZeroErrors(string caseName, string declaration)
   {
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         {{declaration}}
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var driver = CSharpGeneratorDriver.Create(new LeasesGenerator());
      driver.RunGeneratorsAndUpdateCompilation(compilation, out var updatedCompilation, out var genDiagnostics);

      var compileDiagnostics = updatedCompilation.GetDiagnostics()
         .Where(static d => d.Severity >= DiagnosticSeverity.Warning)
         .ToList();

      await Assert.That(caseName.Length).IsGreaterThan(0);
      await Assert.That(genDiagnostics.Length).IsEqualTo(0);
      await Assert.That(compileDiagnostics.Count).IsEqualTo(0);
   }

   [Test]
   [MatrixDataSource]
   public async Task PrefixAndTtlCombinationsCompileAndEmitExpectedCode(
      [Matrix(null, "", "svc", "billing.v2")] string? prefix,
      [Matrix(0, 5, 60)] int ttlSeconds,
      [Matrix(0, 3)] int timeoutSeconds)
   {
      var prefixArg = prefix is null ? string.Empty : $"(Prefix = \"{prefix}\")";
      var source = $$"""
         using Beskar.Leases.Contracts.Attributes;

         namespace MatrixCases;

         [LeaseCatalog{{prefixArg}}]
         [GlobalLease("Sync", TtlSeconds = {{ttlSeconds}}, AcquireTimeoutSeconds = {{timeoutSeconds}})]
         [KeyedLease("Item", TtlSeconds = {{ttlSeconds}}, AcquireTimeoutSeconds = {{timeoutSeconds}})]
         public static partial class MatrixCatalog;
         """;

      var compilation = CreateCompilation([CSharpSyntaxTree.ParseText(source)]);
      var driver = CSharpGeneratorDriver.Create(new LeasesGenerator());
      driver.RunGeneratorsAndUpdateCompilation(compilation, out var updatedCompilation, out var genDiagnostics);

      var compileDiagnostics = updatedCompilation.GetDiagnostics()
         .Where(static d => d.Severity >= DiagnosticSeverity.Warning)
         .ToList();

      await Assert.That(genDiagnostics.Length).IsEqualTo(0);
      await Assert.That(compileDiagnostics.Count).IsEqualTo(0);
      await Assert.That(updatedCompilation.SyntaxTrees.Count()).IsEqualTo(2);
   }

   [Test]
   public async Task UnrelatedEditHitsIncrementalCacheAndPipelineContainsZeroForbiddenRoslynObjects()
   {
      var catalogSource = """
         using Beskar.Leases.Contracts.Attributes;
         namespace CacheTest;
         [LeaseCatalog(Prefix = "cached")]
         [GlobalLease("JobA", TtlSeconds = 30)]
         [KeyedLease("Order", TtlSeconds = 15)]
         [LeaderElectionLease("Lead")]
         public static partial class CachedLeases;
         """;

      var unrelatedV1 = """
         namespace CacheTest;
         public sealed class UnrelatedHelper
         {
            public int Compute(int x) => x + 1;
         }
         """;

      var unrelatedV2 = """
         namespace CacheTest;
         public sealed class UnrelatedHelper
         {
            public int Compute(int x) => x + 99;
         }
         public struct UnrelatedStruct { public int Value; }
         public record UnrelatedRecord(string Name);
         """;

      var catalogTree = CSharpSyntaxTree.ParseText(catalogSource, path: "CachedLeases.cs");
      var helperTree1 = CSharpSyntaxTree.ParseText(unrelatedV1, path: "UnrelatedHelper.cs");
      var helperTree2 = CSharpSyntaxTree.ParseText(unrelatedV2, path: "UnrelatedHelper.cs");

      var comp1 = CreateCompilation([catalogTree, helperTree1]);
      var generator = new LeasesGenerator();

      GeneratorDriver driver = CSharpGeneratorDriver.Create(
         [generator.AsSourceGenerator()],
         driverOptions: new GeneratorDriverOptions(default, trackIncrementalGeneratorSteps: true));

      driver = driver.RunGenerators(comp1);
      var comp2 = comp1.ReplaceSyntaxTree(helperTree1, helperTree2);
      driver = driver.RunGenerators(comp2);

      var runResult = driver.GetRunResult().Results[0];
      var stepOutputs = runResult.TrackedSteps["LeaseCatalogs"]
         .SelectMany(static s => s.Outputs)
         .ToList();

      await Assert.That(stepOutputs.Count).IsEqualTo(1);
      await Assert.That(stepOutputs[0].Reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged).IsTrue();

      var sourceOutputSteps = runResult.TrackedOutputSteps
         .SelectMany(static kv => kv.Value)
         .SelectMany(static s => s.Outputs)
         .ToList();

      await Assert.That(sourceOutputSteps.Count).IsGreaterThan(0);
      await Assert.That(sourceOutputSteps.All(static o => o.Reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged)).IsTrue();

      var visited = new HashSet<object>(ReferenceEqualityComparer.Instance);

      foreach (var item in stepOutputs)
      {
         AssertNoForbiddenPipelineObjects(item.Value, visited);
      }
   }

   [Test]
   public async Task EditingOneCatalogLeavesSiblingCatalogCachedAndOutputIsOrderDeterministic()
   {
      var catA1 = """
         using Beskar.Leases.Contracts.Attributes;
         namespace Multi;
         [LeaseCatalog(Prefix = "a")]
         [GlobalLease("LockA", TtlSeconds = 10)]
         public static partial class CatalogA;
         """;

      var catA2 = catA1.Replace("TtlSeconds = 10", "TtlSeconds = 20", StringComparison.Ordinal);

      var catB = """
         using Beskar.Leases.Contracts.Attributes;
         namespace Multi;
         public partial class Outer
         {
            [LeaseCatalog(Prefix = "b")]
            [KeyedLease("ItemB", TtlSeconds = 30)]
            public static partial class CatalogB;
         }
         """;

      var treeA1 = CSharpSyntaxTree.ParseText(catA1, path: "CatalogA.cs");
      var treeA2 = CSharpSyntaxTree.ParseText(catA2, path: "CatalogA.cs");
      var treeB = CSharpSyntaxTree.ParseText(catB, path: "CatalogB.cs");

      var comp1 = CreateCompilation([treeA1, treeB]);
      var generator = new LeasesGenerator();

      GeneratorDriver driver = CSharpGeneratorDriver.Create(
         [generator.AsSourceGenerator()],
         driverOptions: new GeneratorDriverOptions(default, trackIncrementalGeneratorSteps: true));

      driver = driver.RunGenerators(comp1);
      var comp2 = comp1.ReplaceSyntaxTree(treeA1, treeA2);
      driver = driver.RunGenerators(comp2);

      var runResult = driver.GetRunResult().Results[0];
      var outputs = runResult.TrackedSteps["LeaseCatalogs"]
         .SelectMany(static s => s.Outputs)
         .ToList();

      await Assert.That(outputs.Count).IsEqualTo(2);
      await Assert.That(outputs.Count(static o => o.Reason == IncrementalStepRunReason.Modified)).IsEqualTo(1);
      await Assert.That(outputs.Count(static o => o.Reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged)).IsEqualTo(1);

      var visited = new HashSet<object>(ReferenceEqualityComparer.Instance);

      foreach (var item in outputs)
      {
         AssertNoForbiddenPipelineObjects(item.Value, visited);
      }

      var forward = CSharpGeneratorDriver.Create(new LeasesGenerator()).RunGenerators(CreateCompilation([treeA2, treeB])).GetRunResult();
      var reverse = CSharpGeneratorDriver.Create(new LeasesGenerator()).RunGenerators(CreateCompilation([treeB, treeA2])).GetRunResult();

      var forwardMap = forward.Results[0].GeneratedSources.ToDictionary(static s => s.HintName, static s => s.SourceText.ToString(), StringComparer.Ordinal);
      var reverseMap = reverse.Results[0].GeneratedSources.ToDictionary(static s => s.HintName, static s => s.SourceText.ToString(), StringComparer.Ordinal);

      await Assert.That(forwardMap.Count).IsEqualTo(2);
      await Assert.That(reverseMap.Count).IsEqualTo(2);

      foreach (var pair in forwardMap)
      {
         await Assert.That(reverseMap[pair.Key]).IsEqualTo(pair.Value);
      }
   }

   [Test]
   public async Task FastPathRejectsNonAttributedClassesStructsAndForeignSameNamedAttributesWithoutInvalidatingCachedCatalog()
   {
      var validCatalog = """
         using Beskar.Leases.Contracts.Attributes;
         namespace FastPath;
         [LeaseCatalog]
         [GlobalLease("Valid")]
         public static partial class ValidCatalog;
         """;

      var noiseV1 = """
         namespace FastPath;
         public sealed class PlainA { }
         """;

      var noiseV2 = """
         using System;
         namespace FakeNamespace
         {
            [AttributeUsage(AttributeTargets.Class)]
            public sealed class LeaseCatalogAttribute : Attribute { }
         }
         namespace FastPath
         {
            public sealed class PlainA { }
            [FakeNamespace.LeaseCatalog]
            public static partial class ImpostorCatalog { }
            public struct PlainStruct { }
            public interface IPlain { }
         }
         """;

      var validTree = CSharpSyntaxTree.ParseText(validCatalog, path: "ValidCatalog.cs");
      var noiseTree1 = CSharpSyntaxTree.ParseText(noiseV1, path: "Noise.cs");
      var noiseTree2 = CSharpSyntaxTree.ParseText(noiseV2, path: "Noise.cs");

      var comp1 = CreateCompilation([validTree, noiseTree1]);
      var generator = new LeasesGenerator();

      GeneratorDriver driver = CSharpGeneratorDriver.Create(
         [generator.AsSourceGenerator()],
         driverOptions: new GeneratorDriverOptions(default, trackIncrementalGeneratorSteps: true));

      driver = driver.RunGenerators(comp1);
      var comp2 = comp1.ReplaceSyntaxTree(noiseTree1, noiseTree2);
      driver = driver.RunGenerators(comp2);

      var runResult = driver.GetRunResult().Results[0];
      var outputs = runResult.TrackedSteps["LeaseCatalogs"]
         .SelectMany(static s => s.Outputs)
         .ToList();

      await Assert.That(outputs.Count).IsEqualTo(1);
      await Assert.That(outputs[0].Reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged).IsTrue();
      await Assert.That(runResult.GeneratedSources.Length).IsEqualTo(1);
   }

   private static void AssertNoForbiddenPipelineObjects(object? value, HashSet<object> visited)
   {
      if (value is null)
      {
         return;
      }

      var type = value.GetType();

      if (type.IsPrimitive || type == typeof(string) || type.IsEnum)
      {
         return;
      }

      if (value is ISymbol or SyntaxNode or SemanticModel or Location or Compilation)
      {
         throw new InvalidOperationException($"Forbidden Roslyn object '{type.FullName}' found in incremental generator pipeline.");
      }

      if (type.IsArray || (value is IList && !IsValueEquatableSequence(type)) || value is IDictionary)
      {
         throw new InvalidOperationException($"Forbidden reference-compared collection '{type.FullName}' found in incremental generator pipeline.");
      }

      if (!type.IsValueType && !visited.Add(value))
      {
         return;
      }

      if (IsValueEquatableSequence(type))
      {
         foreach (var element in (IEnumerable)value)
         {
            AssertNoForbiddenPipelineObjects(element, visited);
         }

         return;
      }

      var fields = type.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

      for (var i = 0; i < fields.Length; i++)
      {
         AssertNoForbiddenPipelineObjects(fields[i].GetValue(value), visited);
      }
   }

   private static bool IsValueEquatableSequence(Type type)
      => type.IsGenericType && type.Name.StartsWith("SequenceArray`", StringComparison.Ordinal);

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
         "LeasesGeneratorTestAssembly",
         trees,
         references,
         new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
   }
}
