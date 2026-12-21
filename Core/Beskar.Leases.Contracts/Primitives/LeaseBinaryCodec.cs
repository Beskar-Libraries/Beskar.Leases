using System.Text;
using Beskar.Leases.Contracts.Enums;
using Beskar.Memory.Buffers;
using Beskar.Memory.Writers;

namespace Beskar.Leases.Contracts.Primitives;

/// <summary>
/// Zero-reflection, bounds-checked binary encoding helpers shared across snapshots, Raft replication, and MQTT lease frames.
/// </summary>
public static class LeaseBinaryCodec
{
   /// <summary>Maximum decoded UTF-8 byte length permitted for a single binary string field.</summary>
   public const int MaxStringByteLength = 4096;

   /// <summary>Writes a length-prefixed UTF-8 string into <paramref name="writer"/>.</summary>
   public static void WriteUtf8String(ref ByteWriter writer, string? value)
   {
      if (string.IsNullOrEmpty(value))
      {
         writer.WriteLittleEndian(0);
         return;
      }

      var byteCount = Encoding.UTF8.GetByteCount(value);
      writer.WriteLittleEndian(byteCount);
      writer.WriteString(value, Encoding.UTF8);
   }

   /// <summary>Attempts to read a length-prefixed UTF-8 string with strict upper-bound and remaining-byte checks.</summary>
   public static bool TryReadUtf8String(ref ByteReader reader, out string value, int maxByteLength = MaxStringByteLength)
   {
      if (reader.BytesRemaining < 4)
      {
         value = string.Empty;
         return false;
      }

      var length = reader.ReadLittleEndian<int>();

      if (length < 0 || length > maxByteLength || length > reader.BytesRemaining)
      {
         value = string.Empty;
         return false;
      }

      if (length == 0)
      {
         value = string.Empty;
         return true;
      }

      value = Encoding.UTF8.GetString(reader.ReadBytes(length));
      return true;
   }

   /// <summary>Writes a <see cref="LeaseResource"/> into <paramref name="writer"/>.</summary>
   public static void WriteResource(ref ByteWriter writer, LeaseResource resource)
   {
      writer.WriteByte((byte)resource.Kind);
      WriteUtf8String(ref writer, resource.Scope);
      WriteUtf8String(ref writer, resource.Key);
   }

   /// <summary>Attempts to read a validated <see cref="LeaseResource"/> with strict bounds checking.</summary>
   public static bool TryReadResource(ref ByteReader reader, out LeaseResource resource)
   {
      if (reader.BytesRemaining < 9)
      {
         resource = default;
         return false;
      }

      var rawKind = reader.ReadByte();

      if (rawKind is < 1 or > 7)
      {
         resource = default;
         return false;
      }

      var maxSegmentBytes = LeaseValidation.MaxSegmentLength * 4;

      if (!TryReadUtf8String(ref reader, out var scope, maxSegmentBytes)
         || !TryReadUtf8String(ref reader, out var key, maxSegmentBytes))
      {
         resource = default;
         return false;
      }

      var candidate = new LeaseResource((LeaseResourceKind)rawKind, scope, key);

      if (LeaseValidation.ValidateResource(candidate).Failed)
      {
         resource = default;
         return false;
      }

      resource = candidate;
      return true;
   }

   /// <summary>Attempts to read a UTC <see cref="DateTimeOffset"/> tick value with strict range validation.</summary>
   public static bool TryReadUtcDateTimeOffset(ref ByteReader reader, out DateTimeOffset value)
   {
      if (reader.BytesRemaining < 8)
      {
         value = default;
         return false;
      }

      var ticks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(ticks))
      {
         value = default;
         return false;
      }

      value = new DateTimeOffset(ticks, TimeSpan.Zero);
      return true;
   }
}
