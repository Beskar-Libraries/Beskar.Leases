using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Buffers;
using Beskar.Memory.Results;
using Beskar.Memory.Writers;

namespace Beskar.Leases.Raft;

internal static class RaftLeaseWireProtocol
{
   public const byte OpAcquire = 1;
   public const byte OpRenew = 2;
   public const byte OpRelease = 3;
   public const byte OpForceRevoke = 4;
   public const byte OpPurgeExpired = 5;
   public const byte OpUpgrade = 6;
   public const byte OpDowngrade = 7;
   public const byte OpRevokeByOwner = 8;

   public static byte[] EncodeAcquire(LeaseAcquireRequest request, long nowUtcTicks)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpAcquire);
         writer.WriteLittleEndian(nowUtcTicks);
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

   public static byte[] EncodeRenew(LeaseResource resource, string leaseId, FencingToken token, TimeSpan ttl, long nowUtcTicks)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpRenew);
         writer.WriteLittleEndian(nowUtcTicks);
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

   public static byte[] EncodeRelease(LeaseResource resource, string leaseId, FencingToken token)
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

   public static byte[] EncodeForceRevoke(LeaseResource resource, string? leaseId)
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

   public static byte[] EncodePurge(long nowUtcTicks)
   {
      Span<byte> initial = stackalloc byte[16];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpPurgeExpired);
         writer.WriteLittleEndian(nowUtcTicks);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   public static byte[] EncodeUpgrade(LeaseResource resource, string leaseId, FencingToken token, TimeSpan ttl, long nowUtcTicks)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpUpgrade);
         writer.WriteLittleEndian(nowUtcTicks);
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

   public static byte[] EncodeDowngrade(LeaseResource resource, string leaseId, FencingToken token, TimeSpan ttl, long nowUtcTicks)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteByte(OpDowngrade);
         writer.WriteLittleEndian(nowUtcTicks);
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

   public static byte[] EncodeRevokeByOwner(string ownerId)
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

   public static byte[] EncodeOkReply() => [1];

   public static Result<LeaseGrant, LeaseError> DecodeGrantReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty Raft grant reply."));
      }

      var reader = new ByteReader(payload);
      var ok = reader.ReadByte() != 0;

      if (!ok)
      {
         return new(ReadError(ref reader));
      }

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || reader.BytesRemaining < 1)
      {
         return new(LeaseError.CorruptedData("Truncated Raft grant reply."));
      }

      var rawMode = reader.ReadByte();

      if (rawMode is < 1 or > 3)
      {
         return new(LeaseError.CorruptedData("Invalid lease mode in Raft grant reply."));
      }

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 32)
      {
         return new(LeaseError.CorruptedData("Truncated Raft grant fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var acquired = new DateTimeOffset(reader.ReadLittleEndian<long>(), TimeSpan.Zero);
      var expires = new DateTimeOffset(reader.ReadLittleEndian<long>(), TimeSpan.Zero);
      var active = reader.ReadLittleEndian<int>();
      var maxConc = reader.ReadLittleEndian<int>();

      return new(new LeaseGrant(resource, (LeaseMode)rawMode, ownerId, leaseId, token, acquired, expires, active, maxConc));
   }

   public static Result<long, LeaseError> DecodeLongReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty Raft reply."));
      }

      var reader = new ByteReader(payload);

      if (reader.ReadByte() == 0)
      {
         return new(ReadError(ref reader));
      }

      if (reader.BytesRemaining < 8)
      {
         return new(LeaseError.CorruptedData("Truncated Raft numeric reply."));
      }

      return new(reader.ReadLittleEndian<long>());
   }

   public static VoidResult<LeaseError> DecodeVoidReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty Raft reply."));
      }

      var reader = new ByteReader(payload);
      return reader.ReadByte() != 0 ? new() : new(ReadError(ref reader));
   }

   public static Result<IReadOnlyList<LeaseResource>, LeaseError> DecodeResourcesReply(ReadOnlySpan<byte> payload)
   {
      if (payload.IsEmpty)
      {
         return new(LeaseError.CorruptedData("Empty Raft resources reply."));
      }

      var reader = new ByteReader(payload);

      if (reader.ReadByte() == 0)
      {
         return new(ReadError(ref reader));
      }

      if (reader.BytesRemaining < 4)
      {
         return new(LeaseError.CorruptedData("Truncated Raft resources count."));
      }

      var count = reader.ReadLittleEndian<int>();

      if (count < 0 || count > reader.BytesRemaining)
      {
         return new(LeaseError.CorruptedData("Invalid Raft resources count."));
      }

      var list = new List<LeaseResource>(count);

      for (var i = 0; i < count; i++)
      {
         if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource))
         {
            return new(LeaseError.CorruptedData("Truncated Raft resource item."));
         }

         list.Add(resource);
      }

      return new(list);
   }

   private static LeaseError ReadError(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 1)
      {
         return LeaseError.CorruptedData("Truncated Raft error payload.");
      }

      var code = (LeaseErrorCode)reader.ReadByte();
      return LeaseBinaryCodec.TryReadUtf8String(ref reader, out var msg)
         ? LeaseError.Create(code, msg)
         : LeaseError.CorruptedData("Truncated Raft error message.");
   }
}
