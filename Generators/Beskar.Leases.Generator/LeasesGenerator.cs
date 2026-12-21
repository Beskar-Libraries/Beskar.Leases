using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Beskar.Leases.Generator;

/// <summary>
/// Incremental Roslyn source generator emitting strongly-typed, reflection-free
/// <c>LeaseDescriptor</c> and <c>ILeaderElection</c> factories for <c>[LeaseCatalog]</c> classes.
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed partial class LeasesGenerator : IIncrementalGenerator
{
   /// <summary>Gets the generator identifier stamped onto <c>[GeneratedCode]</c>.</summary>
   public const string GeneratorName = "Beskar.Leases.Generator";

   /// <summary>Gets the generator version stamped onto <c>[GeneratedCode]</c>.</summary>
   public const string GeneratorVersion = "11.0.0";

   /// <summary>Gets the incremental tracking step name for catalog transforms.</summary>
   internal const string CatalogsTrackingName = "LeaseCatalogs";

   /// <inheritdoc />
   public void Initialize(IncrementalGeneratorInitializationContext context)
   {
      var catalogs = context.SyntaxProvider.ForAttributeWithMetadataName(
         LeaseCatalogAttributeFullName,
         predicate: static (node, _) => node is ClassDeclarationSyntax,
         transform: static (ctx, ct) => Transform(ctx, ct))
         .WithTrackingName(CatalogsTrackingName);

      context.RegisterSourceOutput(catalogs, static (spc, maybeSpec) => Render(spc, maybeSpec));
   }
}
