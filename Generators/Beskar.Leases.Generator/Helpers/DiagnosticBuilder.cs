using System;
using System.Collections.Immutable;
using Microsoft.CodeAnalysis;

namespace Beskar.Leases.Generator.Helpers;

internal sealed class DiagnosticBuilder<T>
   where T : IEquatable<T>
{
   private ImmutableArray<DiagnosticSpec>.Builder? _diagnostics;

   public bool HasDiagnostics => _diagnostics is { Count: > 0 };

   public void Report(string diagnosticId, Location? location, params string[] args)
   {
      _diagnostics ??= ImmutableArray.CreateBuilder<DiagnosticSpec>();
      _diagnostics.Add(DiagnosticSpec.FromLocation(diagnosticId, location, args));
   }

   public MaybeSpec<T> BuildSuccess(T value)
   {
      var list = _diagnostics is null
         ? SequenceArray<DiagnosticSpec>.Empty
         : new SequenceArray<DiagnosticSpec>(_diagnostics.ToImmutable());

      return new MaybeSpec<T>(value, HasValue: true, list);
   }

   public MaybeSpec<T> BuildFailure()
   {
      var list = _diagnostics is null
         ? SequenceArray<DiagnosticSpec>.Empty
         : new SequenceArray<DiagnosticSpec>(_diagnostics.ToImmutable());

      return new MaybeSpec<T>(default, HasValue: false, list);
   }
}
