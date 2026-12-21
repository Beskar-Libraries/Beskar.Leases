using Beskar.Leases.Generator.Helpers;
using Beskar.Leases.Generator.Models;
using Beskar.Leases.Generator.Rendering;
using Microsoft.CodeAnalysis;

namespace Beskar.Leases.Generator;

public sealed partial class LeasesGenerator
{
   private static void Render(SourceProductionContext context, MaybeSpec<LeaseCatalogSpec> maybeSpec)
   {
      for (var i = 0; i < maybeSpec.Diagnostics.Count; i++)
      {
         var spec = maybeSpec.Diagnostics[i];

         if (DiagnosticDescriptors.TryGetValue(spec.DiagnosticId, out var descriptor))
         {
            context.ReportDiagnostic(Diagnostic.Create(descriptor, spec.ToLocation(), spec.ToObjectArguments()));
         }
      }

      if (!maybeSpec.HasValue)
      {
         return;
      }

      var renderer = new LeaseCatalogRenderer(context, maybeSpec.Value);
      renderer.Render();
   }
}
