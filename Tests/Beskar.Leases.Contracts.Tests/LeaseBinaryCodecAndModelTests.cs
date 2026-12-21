using System.Globalization;
using System.Text;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Buffers;
using Beskar.Memory.Writers;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Contracts.Tests;

public sealed class LeaseBinaryCodecAndModelTests
{
   [Test]
   [Arguments(null, "")]
   [Arguments("", "")]
   [Arguments("a", "a")]
   [Arguments("hello-world", "hello-world")]
   [Arguments("unicode-日本語-ключ-🔐", "unicode-日本語-ключ-🔐")]
   public async Task Utf8StringRoundTripsCleanly(string? input, string expected)
   {
      var payload = EncodeString(input);
      var (ok, decoded, remaining) = DecodeString(payload);

      await Assert.That(ok).IsTrue();
      await Assert.That(decoded).IsEqualTo(expected);
      await Assert.That(remaining).IsEqualTo(0);
   }

   [Test]
   public async Task Utf8StringRoundTripsAtExactMaxByteLength()
   {
      var maxText = new string('z', LeaseBinaryCodec.MaxStringByteLength);
      var payload = EncodeString(maxText);
      var (ok, decoded, _) = DecodeString(payload);

      await Assert.That(ok).IsTrue();
      await Assert.That(decoded).IsEqualTo(maxText);
   }

   [Test]
   [Arguments(-1)]
   [Arguments(-100)]
   [Arguments(int.MinValue)]
   [Arguments(LeaseBinaryCodec.MaxStringByteLength + 1)]
   [Arguments(int.MaxValue)]
   [Arguments(100)]
   public async Task TryReadUtf8StringRejectsAdversarialLengthHeaders(int declaredLength)
   {
      var payload = EncodeHostileLengthHeader(declaredLength);
      var (ok, decoded, _) = DecodeString(payload);

      await Assert.That(ok).IsFalse();
      await Assert.That(decoded).IsEqualTo(string.Empty);
   }

   [Test]
   [Arguments(0)]
   [Arguments(1)]
   [Arguments(2)]
   [Arguments(3)]
   public async Task TryReadUtf8StringRejectsTruncatedHeader(int byteCount)
   {
      var raw = new byte[byteCount];
      var reader = new ByteReader(raw);
      var ok = LeaseBinaryCodec.TryReadUtf8String(ref reader, out _);

      await Assert.That(ok).IsFalse();
   }

   [Test]
   [Arguments(LeaseResourceKind.Global, "global", "nightly")]
   [Arguments(LeaseResourceKind.Entity, "order", "ord-42")]
   [Arguments(LeaseResourceKind.Table, "public", "invoices")]
   [Arguments(LeaseResourceKind.TableRow, "public.invoices", "r-7")]
   [Arguments(LeaseResourceKind.Partition, "orders", "15")]
   [Arguments(LeaseResourceKind.Tenant, "tenant-eu", "seats")]
   [Arguments(LeaseResourceKind.Custom, "app", "日本語")]
   public async Task ResourceRoundTripsAndRejectsEveryTruncatedPrefix(
      LeaseResourceKind kind,
      string scope,
      string key)
   {
      var resource = new LeaseResource(kind, scope, key);
      var payload = EncodeResource(resource);

      var (fullOk, decoded, remaining) = DecodeResource(payload);

      await Assert.That(fullOk).IsTrue();
      await Assert.That(decoded).IsEqualTo(resource);
      await Assert.That(remaining).IsEqualTo(0);

      for (var cut = 0; cut < payload.Length; cut++)
      {
         var (truncOk, _, _) = DecodeResource(payload[..cut]);
         await Assert.That(truncOk).IsFalse();
      }
   }

   [Test]
   [Arguments((byte)0)]
   [Arguments((byte)8)]
   [Arguments((byte)255)]
   public async Task TryReadResourceRejectsInvalidKindByte(byte badKind)
   {
      var payload = EncodeRawResource(badKind, "scope", "key");
      var (ok, _, _) = DecodeResource(payload);

      await Assert.That(ok).IsFalse();
   }

   [Test]
   public async Task TryReadResourceRejectsOversizedSegmentBytes()
   {
      var oversized = new string('a', LeaseValidation.MaxSegmentLength * 4 + 1);
      var payload = EncodeRawResource((byte)LeaseResourceKind.Global, oversized, "k");
      var (ok, _, _) = DecodeResource(payload);

      await Assert.That(ok).IsFalse();
   }

   [Test]
   [Arguments("", "k")]
   [Arguments("s", "")]
   [Arguments("a:b", "c")]
   [Arguments("a", "b:c")]
   [Arguments("bad\nscope", "k")]
   [Arguments("scope", "bad\0key")]
   public async Task TryReadResourceRejectsInvalidSegments(string scope, string key)
   {
      var payload = EncodeRawResource((byte)LeaseResourceKind.Custom, scope, key);
      var (ok, _, _) = DecodeResource(payload);

      await Assert.That(ok).IsFalse();
   }

   [Test]
   [Arguments(0L, true)]
   [Arguments(639000000000000000L, true)]
   [Arguments(-1L, false)]
   [Arguments(long.MinValue, false)]
   [Arguments(long.MaxValue, false)]
   public async Task TryReadUtcDateTimeOffsetValidatesTickBounds(long ticks, bool expectedOk)
   {
      var bytes = BitConverter.GetBytes(ticks);
      var reader = new ByteReader(bytes);
      var ok = LeaseBinaryCodec.TryReadUtcDateTimeOffset(ref reader, out var parsed);

      await Assert.That(ok).IsEqualTo(expectedOk);

      if (expectedOk)
      {
         await Assert.That(parsed.UtcTicks).IsEqualTo(ticks);
      }

      var shortReader = new ByteReader(bytes.AsSpan(0, 4));
      await Assert.That(LeaseBinaryCodec.TryReadUtcDateTimeOffset(ref shortReader, out _)).IsFalse();
   }

   [Test]
   [Arguments(LeaseMode.Exclusive, "Exclusive")]
   [Arguments(LeaseMode.Read, "Read")]
   [Arguments(LeaseMode.Semaphore, "Semaphore")]
   public async Task LeaseModeFastEnumStringsMatchExpected(LeaseMode mode, string expected)
   {
      await Assert.That(mode.ToFastString()).IsEqualTo(expected);
   }

   [Test]
   [Arguments(LeaseResourceKind.Global, "Global")]
   [Arguments(LeaseResourceKind.Entity, "Entity")]
   [Arguments(LeaseResourceKind.Table, "Table")]
   [Arguments(LeaseResourceKind.TableRow, "TableRow")]
   [Arguments(LeaseResourceKind.Partition, "Partition")]
   [Arguments(LeaseResourceKind.Tenant, "Tenant")]
   [Arguments(LeaseResourceKind.Custom, "Custom")]
   public async Task LeaseResourceKindFastEnumStringsMatchExpected(LeaseResourceKind kind, string expected)
   {
      await Assert.That(kind.ToFastString()).IsEqualTo(expected);
   }

   [Test]
   [Arguments(LeaseErrorCode.None, "None")]
   [Arguments(LeaseErrorCode.InvalidResource, "InvalidResource")]
   [Arguments(LeaseErrorCode.InvalidOwner, "InvalidOwner")]
   [Arguments(LeaseErrorCode.InvalidOptions, "InvalidOptions")]
   [Arguments(LeaseErrorCode.AlreadyHeld, "AlreadyHeld")]
   [Arguments(LeaseErrorCode.Timeout, "Timeout")]
   [Arguments(LeaseErrorCode.LeaseLost, "LeaseLost")]
   [Arguments(LeaseErrorCode.NotLeader, "NotLeader")]
   [Arguments(LeaseErrorCode.StoreUnavailable, "StoreUnavailable")]
   [Arguments(LeaseErrorCode.CorruptedData, "CorruptedData")]
   [Arguments(LeaseErrorCode.StoreDisposed, "StoreDisposed")]
   [Arguments(LeaseErrorCode.UpgradeBlocked, "UpgradeBlocked")]
   [Arguments(LeaseErrorCode.InvalidModeTransition, "InvalidModeTransition")]
   public async Task LeaseErrorCodeFastEnumStringsMatchExpected(LeaseErrorCode code, string expected)
   {
      await Assert.That(code.ToFastString()).IsEqualTo(expected);
   }

   [Test]
   [Arguments(LeaseEventKind.Acquired, "Acquired")]
   [Arguments(LeaseEventKind.Contended, "Contended")]
   [Arguments(LeaseEventKind.TimedOut, "TimedOut")]
   [Arguments(LeaseEventKind.Renewed, "Renewed")]
   [Arguments(LeaseEventKind.Released, "Released")]
   [Arguments(LeaseEventKind.Lost, "Lost")]
   [Arguments(LeaseEventKind.ForceRevoked, "ForceRevoked")]
   [Arguments(LeaseEventKind.LeaderElected, "LeaderElected")]
   [Arguments(LeaseEventKind.LeaderSteppedDown, "LeaderSteppedDown")]
   [Arguments(LeaseEventKind.StoreError, "StoreError")]
   [Arguments(LeaseEventKind.Upgraded, "Upgraded")]
   [Arguments(LeaseEventKind.Downgraded, "Downgraded")]
   [Arguments(LeaseEventKind.OwnerRevoked, "OwnerRevoked")]
   [Arguments(LeaseEventKind.Reentered, "Reentered")]
   public async Task LeaseEventKindFastEnumStringsMatchExpected(LeaseEventKind kind, string expected)
   {
      await Assert.That(kind.ToFastString()).IsEqualTo(expected);
   }

   [Test]
   public async Task LeaseErrorFactoriesProduceExpectedCodesAndFormattedStrings()
   {
      var res = LeaseResource.Global("test");
      LeaseError[] errors =
      [
         LeaseError.Create(LeaseErrorCode.None, "ok"),
         LeaseError.InvalidResource("bad res"),
         LeaseError.InvalidOwner("bad owner"),
         LeaseError.InvalidOptions("bad opts"),
         LeaseError.AlreadyHeld(res),
         LeaseError.Timeout(res),
         LeaseError.LeaseLost(res),
         LeaseError.NotLeader(),
         LeaseError.NotLeader("node-2"),
         LeaseError.StoreUnavailable("down"),
         LeaseError.CorruptedData("corrupt"),
         LeaseError.StoreDisposed(),
         LeaseError.UpgradeBlocked(res),
         LeaseError.InvalidModeTransition("bad transition")
      ];

      await Assert.That(errors[0].Code).IsEqualTo(LeaseErrorCode.None);
      await Assert.That(errors[1].Code).IsEqualTo(LeaseErrorCode.InvalidResource);
      await Assert.That(errors[2].Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
      await Assert.That(errors[3].Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(errors[4].Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      await Assert.That(errors[5].Code).IsEqualTo(LeaseErrorCode.Timeout);
      await Assert.That(errors[6].Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(errors[7].Code).IsEqualTo(LeaseErrorCode.NotLeader);
      await Assert.That(errors[8].Message).Contains("node-2");
      await Assert.That(errors[9].Code).IsEqualTo(LeaseErrorCode.StoreUnavailable);
      await Assert.That(errors[10].Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That(errors[11].Code).IsEqualTo(LeaseErrorCode.StoreDisposed);
      await Assert.That(errors[12].Code).IsEqualTo(LeaseErrorCode.UpgradeBlocked);
      await Assert.That(errors[13].Code).IsEqualTo(LeaseErrorCode.InvalidModeTransition);

      for (var i = 0; i < errors.Length; i++)
      {
         await Assert.That(errors[i].ToString()).Contains(errors[i].Code.ToFastString());
      }
   }

   [Test]
   public async Task ModelsHaveExpectedDefaultsAndPreserveValues()
   {
      var managerOptions = new LeaseManagerOptions();
      var leaderOptions = new LeaderElectionOptions();
      var res = LeaseResource.Entity("job", "1");
      var descriptor = new LeaseDescriptor(res, LeaseMode.Semaphore, 5, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(2));
      var acquireReq = new LeaseAcquireRequest(res, LeaseMode.Exclusive, "owner", "lease-1", TimeSpan.FromSeconds(30), 1, "meta");
      var acquireOpts = new LeaseAcquireOptions(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(1), true, "m", true);
      var now = DateTimeOffset.UtcNow;
      var grant = new LeaseGrant(res, LeaseMode.Exclusive, "owner", "lease-1", new FencingToken(7UL), now, now.AddSeconds(30), 1, 1);
      var snapshot = new LeaseSnapshot(res, LeaseMode.Read, "owner", "lease-1", new FencingToken(8UL), now, now.AddSeconds(30), 3, "meta");

      await Assert.That(string.IsNullOrWhiteSpace(managerOptions.OwnerId)).IsFalse();
      await Assert.That(managerOptions.DefaultTtl).IsGreaterThan(TimeSpan.Zero);
      await Assert.That(leaderOptions.LeaseDuration).IsGreaterThan(TimeSpan.Zero);
      await Assert.That(leaderOptions.RetryInterval).IsGreaterThan(TimeSpan.Zero);
      await Assert.That(descriptor.MaxConcurrency).IsEqualTo(5);
      await Assert.That(acquireReq.Metadata).IsEqualTo("meta");
      await Assert.That(acquireOpts.AllowReentry).IsTrue();
      await Assert.That(grant.FencingToken.Value).IsEqualTo(7UL);
      await Assert.That(snapshot.MaxConcurrency).IsEqualTo(3);
      await Assert.That(Encoding.UTF8.GetByteCount(managerOptions.OwnerId)).IsGreaterThan(0);
      await Assert.That(grant.FencingToken.ToString(null, CultureInfo.InvariantCulture)).IsEqualTo("7");
   }

   private static byte[] EncodeString(string? value)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         LeaseBinaryCodec.WriteUtf8String(ref writer, value);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   private static byte[] EncodeHostileLengthHeader(int declaredLength)
   {
      Span<byte> initial = stackalloc byte[16];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteLittleEndian(declaredLength);
         writer.WriteByte(0x41);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   private static byte[] EncodeResource(LeaseResource resource)
   {
      Span<byte> initial = stackalloc byte[128];
      var writer = new ByteWriter(initial);

      try
      {
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   private static byte[] EncodeRawResource(byte rawKind, string scope, string key)
   {
      Span<byte> initial = stackalloc byte[128];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(rawKind);
         LeaseBinaryCodec.WriteUtf8String(ref writer, scope);
         LeaseBinaryCodec.WriteUtf8String(ref writer, key);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   private static (bool Ok, string Value, int Remaining) DecodeString(byte[] payload)
   {
      var reader = new ByteReader(payload);
      var ok = LeaseBinaryCodec.TryReadUtf8String(ref reader, out var decoded);
      return (ok, decoded, reader.BytesRemaining);
   }

   private static (bool Ok, LeaseResource Value, int Remaining) DecodeResource(byte[] payload)
   {
      var reader = new ByteReader(payload);
      var ok = LeaseBinaryCodec.TryReadResource(ref reader, out var decoded);
      return (ok, decoded, reader.BytesRemaining);
   }
}
