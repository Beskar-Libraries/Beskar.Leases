using System;
using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Text;

namespace Beskar.Leases.Generator.Helpers;

internal readonly record struct DiagnosticSpec(
   string DiagnosticId,
   string FilePath,
   TextSpan TextSpan,
   LinePositionSpan LineSpan,
   SequenceArray<string> Arguments)
{
   public static DiagnosticSpec FromLocation(
      string diagnosticId,
      Location? location,
      params string[] args)
   {
      var filePath = string.Empty;
      var textSpan = default(TextSpan);
      var lineSpan = default(LinePositionSpan);

      if (location is not null && location.IsInSource)
      {
         var mapped = location.GetLineSpan();
         filePath = mapped.Path ?? string.Empty;
         textSpan = location.SourceSpan;
         lineSpan = mapped.Span;
      }

      var builder = ImmutableArray.CreateBuilder<string>(args.Length);

      for (var i = 0; i < args.Length; i++)
      {
         builder.Add(args[i]);
      }

      return new DiagnosticSpec(diagnosticId, filePath, textSpan, lineSpan, new SequenceArray<string>(builder.MoveToImmutable()));
   }

   public Location ToLocation()
      => string.IsNullOrEmpty(FilePath) ? Location.None : Location.Create(FilePath, TextSpan, LineSpan);

   public object[] ToObjectArguments()
   {
      var result = new object[Arguments.Count];

      for (var i = 0; i < Arguments.Count; i++)
      {
         result[i] = Arguments[i];
      }

      return result;
   }
}
