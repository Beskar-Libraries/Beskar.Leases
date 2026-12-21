using System.Globalization;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Contracts.Tests;

public sealed class FencingTokenTests
{
   [Test]
   public async Task ZeroTokenIsInvalidAndNextProducesOne()
   {
      var zero = FencingToken.Zero;
      var one = zero.Next();

      await Assert.That(zero.Value).IsEqualTo(0UL);
      await Assert.That(zero.IsValid).IsFalse();
      await Assert.That(one.Value).IsEqualTo(1UL);
      await Assert.That(one.IsValid).IsTrue();
   }

   [Test]
   public async Task NextThrowsOverflowExceptionAtMaxValue()
   {
      var max = new FencingToken(ulong.MaxValue);

      await Assert.That(() => max.Next()).Throws<OverflowException>();
   }

   [Test]
   [MatrixDataSource]
   public async Task ComparisonOperatorsAndCompareToAreConsistent(
      [Matrix(0UL, 1UL, 2UL, 42UL, 1_000_000UL, ulong.MaxValue)] ulong leftValue,
      [Matrix(0UL, 1UL, 2UL, 42UL, 1_000_000UL, ulong.MaxValue)] ulong rightValue)
   {
      var left = new FencingToken(leftValue);
      var right = new FencingToken(rightValue);

      await Assert.That(left.CompareTo(right)).IsEqualTo(leftValue.CompareTo(rightValue));
      await Assert.That(left < right).IsEqualTo(leftValue < rightValue);
      await Assert.That(left <= right).IsEqualTo(leftValue <= rightValue);
      await Assert.That(left > right).IsEqualTo(leftValue > rightValue);
      await Assert.That(left >= right).IsEqualTo(leftValue >= rightValue);
      await Assert.That(left == right).IsEqualTo(leftValue == rightValue);
      await Assert.That(left != right).IsEqualTo(leftValue != rightValue);
   }

   [Test]
   [Arguments(0UL, "0")]
   [Arguments(1UL, "1")]
   [Arguments(42UL, "42")]
   [Arguments(999_999_999UL, "999999999")]
   [Arguments(ulong.MaxValue, "18446744073709551615")]
   public async Task FormattingAndParsingRoundTripAcrossStringAndSpan(ulong value, string expected)
   {
      var token = new FencingToken(value);
      Span<char> buffer = stackalloc char[32];

      var formattedOk = token.TryFormat(buffer, out var written, default, CultureInfo.InvariantCulture);
      var spanText = new string(buffer[..written]);
      var parsedFromString = FencingToken.Parse(expected, CultureInfo.InvariantCulture);
      var parsedFromSpan = FencingToken.Parse(expected.AsSpan(), CultureInfo.InvariantCulture);
      var tryStringOk = FencingToken.TryParse(expected, CultureInfo.InvariantCulture, out var tryStringVal);
      var trySpanOk = FencingToken.TryParse(expected.AsSpan(), CultureInfo.InvariantCulture, out var trySpanVal);

      await Assert.That(token.ToString()).IsEqualTo(expected);
      await Assert.That(token.ToString(null, CultureInfo.InvariantCulture)).IsEqualTo(expected);
      await Assert.That(formattedOk).IsTrue();
      await Assert.That(spanText).IsEqualTo(expected);
      await Assert.That(parsedFromString).IsEqualTo(token);
      await Assert.That(parsedFromSpan).IsEqualTo(token);
      await Assert.That(tryStringOk).IsTrue();
      await Assert.That(tryStringVal).IsEqualTo(token);
      await Assert.That(trySpanOk).IsTrue();
      await Assert.That(trySpanVal).IsEqualTo(token);
   }

   [Test]
   [Arguments(10UL, 0)]
   [Arguments(10UL, 1)]
   [Arguments(123456UL, 5)]
   [Arguments(ulong.MaxValue, 19)]
   public async Task TryFormatReturnsFalseWhenDestinationTooSmall(ulong value, int bufferLength)
   {
      var token = new FencingToken(value);
      var buffer = new char[bufferLength];

      var ok = token.TryFormat(buffer, out var written, default, CultureInfo.InvariantCulture);

      await Assert.That(ok).IsFalse();
      await Assert.That(written).IsEqualTo(0);
   }

   [Test]
   [Arguments(null)]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("-1")]
   [Arguments("-999")]
   [Arguments("abc")]
   [Arguments("12.34")]
   [Arguments("0x10")]
   [Arguments("18446744073709551616")]
   [Arguments("99999999999999999999999")]
   [Arguments("42a")]
   public async Task TryParseRejectsInvalidStrings(string? input)
   {
      var ok = FencingToken.TryParse(input, CultureInfo.InvariantCulture, out var parsed);

      await Assert.That(ok).IsFalse();
      await Assert.That(parsed).IsEqualTo(FencingToken.Zero);
   }

   [Test]
   public async Task ParseThrowsOnNullAndInvalidInput()
   {
      await Assert.That(() => FencingToken.Parse((string)null!, CultureInfo.InvariantCulture)).Throws<ArgumentNullException>();
      await Assert.That(() => FencingToken.Parse("abc", CultureInfo.InvariantCulture)).Throws<FormatException>();
      await Assert.That(() => FencingToken.Parse("-1", CultureInfo.InvariantCulture)).Throws<OverflowException>();
      await Assert.That(() => FencingToken.Parse("18446744073709551616", CultureInfo.InvariantCulture)).Throws<OverflowException>();
   }

   [Test]
   [Arguments(1UL, "X", "1")]
   [Arguments(255UL, "X4", "00FF")]
   [Arguments(4096UL, "x", "1000")]
   public async Task CustomFormatSpecifiersFormatDeterministically(ulong value, string format, string expected)
   {
      var token = new FencingToken(value);
      var ok = TryFormatCustom(token, format, out var spanText);

      await Assert.That(ok).IsTrue();
      await Assert.That(spanText).IsEqualTo(expected);
      await Assert.That(token.ToString(format, CultureInfo.InvariantCulture)).IsEqualTo(expected);
   }

   private static bool TryFormatCustom(FencingToken token, string format, out string text)
   {
      Span<char> buffer = stackalloc char[16];
      var ok = token.TryFormat(buffer, out var written, format.AsSpan(), CultureInfo.InvariantCulture);
      text = ok ? new string(buffer[..written]) : string.Empty;
      return ok;
   }
}
