using System.Globalization;

namespace Beskar.Leases.Contracts.Primitives;

/// <summary>
/// Strictly monotonic 64-bit fencing token issued on every lease acquisition, upgrade, downgrade, or takeover.
/// Downstream storage systems compare fencing tokens to reject stale writes from paused zombie lock holders.
/// </summary>
/// <param name="Value">Monotonically increasing token value.</param>
public readonly record struct FencingToken(ulong Value)
   : IComparable<FencingToken>, ISpanFormattable, ISpanParsable<FencingToken>
{
   /// <summary>Gets the zero (uninitialized) fencing token.</summary>
   public static FencingToken Zero => default;

   /// <summary>Gets a value indicating whether this token is non-zero.</summary>
   public bool IsValid => Value > 0UL;

   /// <summary>Returns the next strictly greater fencing token.</summary>
   public FencingToken Next() => new(checked(Value + 1UL));

   /// <inheritdoc />
   public int CompareTo(FencingToken other) => Value.CompareTo(other.Value);

   /// <inheritdoc />
   public bool TryFormat(Span<char> destination, out int charsWritten, ReadOnlySpan<char> format = default, IFormatProvider? provider = null)
      => Value.TryFormat(destination, out charsWritten, format, provider ?? CultureInfo.InvariantCulture);

   /// <inheritdoc />
   public string ToString(string? format, IFormatProvider? formatProvider)
      => Value.ToString(format, formatProvider ?? CultureInfo.InvariantCulture);

   /// <inheritdoc />
   public override string ToString()
      => Value.ToString(CultureInfo.InvariantCulture);

   /// <inheritdoc />
   public static FencingToken Parse(string s, IFormatProvider? provider)
   {
      ArgumentNullException.ThrowIfNull(s);
      return Parse(s.AsSpan(), provider);
   }

   /// <inheritdoc />
   public static bool TryParse(string? s, IFormatProvider? provider, out FencingToken result)
   {
      if (s is null)
      {
         result = default;
         return false;
      }

      return TryParse(s.AsSpan(), provider, out result);
   }

   /// <inheritdoc />
   public static FencingToken Parse(ReadOnlySpan<char> s, IFormatProvider? provider)
      => new(ulong.Parse(s, NumberStyles.Integer, provider ?? CultureInfo.InvariantCulture));

   /// <inheritdoc />
   public static bool TryParse(ReadOnlySpan<char> s, IFormatProvider? provider, out FencingToken result)
   {
      if (ulong.TryParse(s, NumberStyles.Integer, provider ?? CultureInfo.InvariantCulture, out var parsed))
      {
         result = new FencingToken(parsed);
         return true;
      }

      result = default;
      return false;
   }

   /// <summary>Greater-than comparison operator.</summary>
   public static bool operator >(FencingToken left, FencingToken right) => left.Value > right.Value;

   /// <summary>Less-than comparison operator.</summary>
   public static bool operator <(FencingToken left, FencingToken right) => left.Value < right.Value;

   /// <summary>Greater-than-or-equal comparison operator.</summary>
   public static bool operator >=(FencingToken left, FencingToken right) => left.Value >= right.Value;

   /// <summary>Less-than-or-equal comparison operator.</summary>
   public static bool operator <=(FencingToken left, FencingToken right) => left.Value <= right.Value;
}
