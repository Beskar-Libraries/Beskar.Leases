using System;

namespace Beskar.Leases.Generator.Helpers;

internal readonly record struct MaybeSpec<T>(
   T? Value,
   bool HasValue,
   SequenceArray<DiagnosticSpec> Diagnostics)
   where T : IEquatable<T>;
