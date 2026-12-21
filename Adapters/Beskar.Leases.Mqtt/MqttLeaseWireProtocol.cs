using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Buffers;
using Beskar.Memory.Results;
using Beskar.Memory.Writers;

namespace Beskar.Leases.Mqtt;

internal static class MqttLeaseWireProtocol
{
   private const int MinEncodedResourceBytes = 9;
   private const int MinEncodedSnapshotBytes = 50;
   private const int MaxInitialListCapacity = 1024;

   public const byte OpAcquire = 1;
   public const byte OpRenew = 2;
   public const byte OpRelease = 3;
   public const byte OpForceRevoke = 4;
   public const byte OpInspect = 5;
   public const byte OpListActive = 6;
   public const byte OpPurgeExpired = 7;
   public const byte OpUpgrade = 8;
   public const byte OpDowngrade = 9;
   public const byte OpRevokeByOwner = 10;
   public const byte OpListByOwner = 11;

   public static string BuildReleaseTopic(string prefix, LeaseResource resource)
      => $"{prefix}{resource.ComputeHash64().ToString("x16", CultureInfo.InvariantCulture)}";

   public static byte[] EncodeAcquireRequest(LeaseAcquireRequest request)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpAcquire);
         LeaseBinaryCodec.WriteResource(ref writer, request.Resource);
         writer.WriteByte((byte)request.Mode);
         LeaseBinaryCodec.WriteUtf8String(ref writer, request.OwnerId);
         LeaseBinaryCodec.WriteUtf8String(ref writer, request.LeaseId);
         writer.WriteLittleEndian(request.Ttl.Ticks);
         writer.WriteLittleEndian(request.MaxConcurrency);
         LeaseBinaryCodec.WriteUtf8String(ref writer, request.Metadata);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeRenewRequest(LeaseResource resource, string leaseId, FencingToken token, TimeSpan ttl)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpRenew);
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         LeaseBinaryCodec.WriteUtf8String(ref writer, leaseId);
         writer.WriteLittleEndian(token.Value);
         writer.WriteLittleEndian(ttl.Ticks);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeReleaseRequest(LeaseResource resource, string leaseId, FencingToken token)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpRelease);
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         LeaseBinaryCodec.WriteUtf8String(ref writer, leaseId);
         writer.WriteLittleEndian(token.Value);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeForceRevokeRequest(LeaseResource resource, string? leaseId)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpForceRevoke);
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         LeaseBinaryCodec.WriteUtf8String(ref writer, leaseId);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeInspectRequest(LeaseResource resource)
   {
      Span<byte> initial = stackalloc byte[128];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpInspect);
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeListActiveRequest(LeaseResourceKind? kindFilter, string? scopePrefix)
   {
      Span<byte> initial = stackalloc byte[128];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpListActive);
         writer.WriteByte(kindFilter.HasValue ? (byte)kindFilter.Value : (byte)0);
         LeaseBinaryCodec.WriteUtf8String(ref writer, scopePrefix);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodePurgeRequest() => [OpPurgeExpired];

   public static byte[] EncodeUpgradeRequest(LeaseResource resource, string leaseId, FencingToken token, TimeSpan ttl)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpUpgrade);
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         LeaseBinaryCodec.WriteUtf8String(ref writer, leaseId);
         writer.WriteLittleEndian(token.Value);
         writer.WriteLittleEndian(ttl.Ticks);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeDowngradeRequest(LeaseResource resource, string leaseId, FencingToken token, TimeSpan ttl)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpDowngrade);
         LeaseBinaryCodec.WriteResource(ref writer, resource);
         LeaseBinaryCodec.WriteUtf8String(ref writer, leaseId);
         writer.WriteLittleEndian(token.Value);
         writer.WriteLittleEndian(ttl.Ticks);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeRevokeByOwnerRequest(string ownerId)
   {
      Span<byte> initial = stackalloc byte[128];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpRevokeByOwner);
         LeaseBinaryCodec.WriteUtf8String(ref writer, ownerId);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeListByOwnerRequest(string ownerId)
   {
      Span<byte> initial = stackalloc byte[128];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpListByOwner);
         LeaseBinaryCodec.WriteUtf8String(ref writer, ownerId);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeErrorReply(LeaseError error)
   {
      Span<byte> initial = stackalloc byte[128];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(0);
         writer.WriteByte((byte)error.Code);
         LeaseBinaryCodec.WriteUtf8String(ref writer, error.Message);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeOkReply() => [1];

   public static byte[] EncodeLongReply(long value)
   {
      Span<byte> initial = stackalloc byte[16];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(1);
         writer.WriteLittleEndian(value);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeGrantReply(LeaseGrant grant)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(1);
         LeaseBinaryCodec.WriteResource(ref writer, grant.Resource);
         writer.WriteByte((byte)grant.Mode);
         LeaseBinaryCodec.WriteUtf8String(ref writer, grant.OwnerId);
         LeaseBinaryCodec.WriteUtf8String(ref writer, grant.LeaseId);
         writer.WriteLittleEndian(grant.FencingToken.Value);
         writer.WriteLittleEndian(grant.AcquiredAtUtc.UtcTicks);
         writer.WriteLittleEndian(grant.ExpiresAtUtc.UtcTicks);
         writer.WriteLittleEndian(grant.ActiveHolders);
         writer.WriteLittleEndian(grant.MaxConcurrency);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeSnapshotsReply(IReadOnlyList<LeaseSnapshot> snapshots)
   {
      Span<byte> initial = stackalloc byte[512];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(1);
         writer.WriteLittleEndian(snapshots.Count);

         for (var i = 0; i < snapshots.Count; i++)
         {
            var s = snapshots[i];
            LeaseBinaryCodec.WriteResource(ref writer, s.Resource);
            writer.WriteByte((byte)s.Mode);
            LeaseBinaryCodec.WriteUtf8String(ref writer, s.OwnerId);
            LeaseBinaryCodec.WriteUtf8String(ref writer, s.LeaseId);
            writer.WriteLittleEndian(s.FencingToken.Value);
            writer.WriteLittleEndian(s.AcquiredAtUtc.UtcTicks);
            writer.WriteLittleEndian(s.ExpiresAtUtc.UtcTicks);
            writer.WriteLittleEndian(s.MaxConcurrency);
            LeaseBinaryCodec.WriteUtf8String(ref writer, s.Metadata);
         }

         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeResourcesReply(IReadOnlyList<LeaseResource> resources)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(1);
         writer.WriteLittleEndian(resources.Count);

         for (var i = 0; i < resources.Count; i++)
         {
            LeaseBinaryCodec.WriteResource(ref writer, resources[i]);
         }

         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static Result<LeaseGrant, LeaseError> DecodeGrantReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty MQTT lease grant reply."));
      }

      var reader = new ByteReader(payload);

      if (reader.ReadByte() == 0)
      {
         return new(ReadError(ref reader));
      }

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource) || reader.BytesRemaining < 1)
      {
         return new(LeaseError.CorruptedData("Truncated MQTT grant reply."));
      }

      var rawMode = reader.ReadByte();

      if (rawMode is < 1 or > 3)
      {
         return new(LeaseError.CorruptedData("Invalid lease mode in MQTT grant reply."));
      }

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId, LeaseValidation.MaxIdentifierLength * 4)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId, LeaseValidation.MaxIdentifierLength * 4)
         || reader.BytesRemaining < 32)
      {
         return new(LeaseError.CorruptedData("Truncated MQTT grant fields."));
      }

      if (LeaseValidation.ValidateOwnerId(ownerId).Failed || LeaseValidation.ValidateOwnerId(leaseId).Failed)
      {
         return new(LeaseError.CorruptedData("Invalid owner or lease identifier in MQTT grant reply."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());

      if (!token.IsValid)
      {
         return new(LeaseError.CorruptedData("Invalid zero fencing token in MQTT grant reply."));
      }

      if (!LeaseBinaryCodec.TryReadUtcDateTimeOffset(ref reader, out var acquired)
         || !LeaseBinaryCodec.TryReadUtcDateTimeOffset(ref reader, out var expires)
         || reader.BytesRemaining != 8)
      {
         return new(LeaseError.CorruptedData("Invalid timestamp or trailing bytes in MQTT grant reply."));
      }

      var active = reader.ReadLittleEndian<int>();
      var maxConc = reader.ReadLittleEndian<int>();

      if (active < 1 || maxConc < 1)
      {
         return new(LeaseError.CorruptedData("Invalid holder or concurrency counts in MQTT grant reply."));
      }

      return new(new LeaseGrant(resource, (LeaseMode)rawMode, ownerId, leaseId, token, acquired, expires, active, maxConc));
   }

   public static Result<long, LeaseError> DecodeLongReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty MQTT lease reply."));
      }

      var reader = new ByteReader(payload);

      if (reader.ReadByte() == 0)
      {
         return new(ReadError(ref reader));
      }

      if (reader.BytesRemaining != 8)
      {
         return new(LeaseError.CorruptedData("Invalid MQTT numeric reply length."));
      }

      return new(reader.ReadLittleEndian<long>());
   }

   public static VoidResult<LeaseError> DecodeVoidReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty MQTT lease reply."));
      }

      var reader = new ByteReader(payload);

      if (reader.ReadByte() == 0)
      {
         return new(ReadError(ref reader));
      }

      return reader.BytesRemaining == 0
         ? new()
         : new(LeaseError.CorruptedData("Unexpected trailing bytes in MQTT acknowledgement reply."));
   }

   public static Result<IReadOnlyList<LeaseSnapshot>, LeaseError> DecodeSnapshotsReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty MQTT snapshot reply."));
      }

      var reader = new ByteReader(payload);

      if (reader.ReadByte() == 0)
      {
         return new(ReadError(ref reader));
      }

      if (reader.BytesRemaining < 4)
      {
         return new(LeaseError.CorruptedData("Truncated MQTT snapshot count."));
      }

      var count = reader.ReadLittleEndian<int>();

      if (count < 0 || count > reader.BytesRemaining / MinEncodedSnapshotBytes)
      {
         return new(LeaseError.CorruptedData("Invalid MQTT snapshot count."));
      }

      var list = new List<LeaseSnapshot>(Math.Min(count, MaxInitialListCapacity));

      for (var i = 0; i < count; i++)
      {
         if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource) || reader.BytesRemaining < 1)
         {
            return new(LeaseError.CorruptedData("Truncated or invalid MQTT snapshot item."));
         }

         var rawMode = reader.ReadByte();

         if (rawMode is < 1 or > 3)
         {
            return new(LeaseError.CorruptedData("Invalid lease mode in MQTT snapshot item."));
         }

         if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId, LeaseValidation.MaxIdentifierLength * 4)
            || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId, LeaseValidation.MaxIdentifierLength * 4)
            || reader.BytesRemaining < 28)
         {
            return new(LeaseError.CorruptedData("Truncated MQTT snapshot fields."));
         }

         if (LeaseValidation.ValidateOwnerId(ownerId).Failed || LeaseValidation.ValidateOwnerId(leaseId).Failed)
         {
            return new(LeaseError.CorruptedData("Invalid owner or lease identifier in MQTT snapshot item."));
         }

         var token = new FencingToken(reader.ReadLittleEndian<ulong>());

         if (!token.IsValid)
         {
            return new(LeaseError.CorruptedData("Invalid zero fencing token in MQTT snapshot item."));
         }

         if (!LeaseBinaryCodec.TryReadUtcDateTimeOffset(ref reader, out var acquired)
            || !LeaseBinaryCodec.TryReadUtcDateTimeOffset(ref reader, out var expires)
            || reader.BytesRemaining < 4)
         {
            return new(LeaseError.CorruptedData("Invalid timestamp in MQTT snapshot item."));
         }

         var maxConc = reader.ReadLittleEndian<int>();

         if (maxConc < 1)
         {
            return new(LeaseError.CorruptedData("Invalid max concurrency in MQTT snapshot item."));
         }

         if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var meta))
         {
            return new(LeaseError.CorruptedData("Truncated MQTT snapshot metadata."));
         }

         var normalizedMeta = string.IsNullOrEmpty(meta) ? null : meta;

         if (LeaseValidation.ValidateMetadata(normalizedMeta).Failed)
         {
            return new(LeaseError.CorruptedData("Oversized metadata in MQTT snapshot item."));
         }

         list.Add(new LeaseSnapshot(resource, (LeaseMode)rawMode, ownerId, leaseId, token, acquired, expires, maxConc, normalizedMeta));
      }

      if (reader.BytesRemaining != 0)
      {
         return new(LeaseError.CorruptedData("Unexpected trailing bytes in MQTT snapshots reply."));
      }

      return new(list);
   }

   public static Result<IReadOnlyList<LeaseResource>, LeaseError> DecodeResourcesReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty MQTT resources reply."));
      }

      var reader = new ByteReader(payload);

      if (reader.ReadByte() == 0)
      {
         return new(ReadError(ref reader));
      }

      if (reader.BytesRemaining < 4)
      {
         return new(LeaseError.CorruptedData("Truncated MQTT resources count."));
      }

      var count = reader.ReadLittleEndian<int>();

      if (count < 0 || count > reader.BytesRemaining / MinEncodedResourceBytes)
      {
         return new(LeaseError.CorruptedData("Invalid MQTT resources count."));
      }

      var list = new List<LeaseResource>(Math.Min(count, MaxInitialListCapacity));

      for (var i = 0; i < count; i++)
      {
         if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource))
         {
            return new(LeaseError.CorruptedData("Truncated or invalid MQTT resource item."));
         }

         list.Add(resource);
      }

      if (reader.BytesRemaining != 0)
      {
         return new(LeaseError.CorruptedData("Unexpected trailing bytes in MQTT resources reply."));
      }

      return new(list);
   }

   private static LeaseError ReadError(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 1)
      {
         return LeaseError.CorruptedData("Truncated MQTT error reply.");
      }

      var rawCode = reader.ReadByte();

      if (!LeaseValidation.IsValidErrorCode(rawCode))
      {
         return LeaseError.CorruptedData("Invalid error code in MQTT error reply.");
      }

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var msg) || reader.BytesRemaining != 0)
      {
         return LeaseError.CorruptedData("Truncated or malformed MQTT error message.");
      }

      return LeaseError.Create((LeaseErrorCode)rawCode, msg);
   }
}
