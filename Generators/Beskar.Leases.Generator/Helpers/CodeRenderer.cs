using Microsoft.CodeAnalysis;

namespace Beskar.Leases.Generator.Helpers;

internal abstract class CodeRenderer
{
   protected SourceProductionContext Context { get; }

   protected CodeRenderer(SourceProductionContext context)
   {
      Context = context;
   }

   public abstract void Render();
}
