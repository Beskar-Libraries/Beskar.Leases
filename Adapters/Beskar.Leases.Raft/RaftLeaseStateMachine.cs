using System.Buffers.Binary;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Storage;
using Beskar.Memory.Buffers;
using Beskar.Memory.Results;
using Beskar.Networking.Raft.StateMachine;

namespace Beskar.Leases.Raft;

/// <summary>
/// Deterministic <see cref="IRaftStateMachine"/> replicating exclusive locks, reader-writer locks
/// with upgrade/downgrade, counting semaphores, bulk owner eviction, and strictly monotonic fencing tokens
/// across a <c>Beskar.Networking.Raft</c> cluster.
/// </summary>
public sealed class RaftLeaseStateMachine : IRaftStateMachine, IAsyncDisposable
{
   private const uint RaftSnapshotMagic = 0x524C5342u;
   private const byte RaftSnapshotVersion = 1;
   private const int RaftSnapshotHeaderLength = 13;

   private readonly InMemoryLeaseStore _localStore;
   private ulong _lastAppliedIndex;
   private long _lastReplicatedUtcTicks;

   /// <summary>Initializes a new <see cref="RaftLeaseStateMachine"/>.</summary>
   public RaftLeaseStateMachine(InMemoryLeaseStoreOptions? options = null, TimeProvider? timeProvider = null)
   {
      var deterministicOptions = new InMemoryLeaseStoreOptions
      {
         ShardCount = 1,
         MaxTrackedResources = options?.MaxTrackedResources ?? 0
      };

      _localStore = new InMemoryLeaseStore(deterministicOptions, timeProvider, trackPendingWriters: false);
   }

   /// <summary>Gets the highest Raft log index applied to this state machine.</summary>
   public ulong LastAppliedIndex => Volatile.Read(ref _lastAppliedIndex);

   /// <summary>Gets the count of active non-expired lease holders replicated in this state machine.</summary>
   public int ActiveHolderCount => _localStore.ActiveHolderCount;

   internal InMemoryLeaseStore LocalStore => _localStore;

   /// <summary>Inspects active holders currently replicated in this state machine.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default)
      => _localStore.InspectAsync(resource, ct);

   /// <summary>Lists active leases currently replicated in this state machine.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default)
      => _localStore.ListActiveAsync(kindFilter, scopePrefix, ct);

   /// <summary>Lists active leases held by <paramref name="ownerId"/> in this state machine.</summary>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
      => _localStore.ListByOwnerAsync(ownerId, ct);

   /// <inheritdoc />
   public ValueTask<ReadOnlyMemory<byte>> ApplyAsync(
      ReadOnlyMemory<byte> command,
      ulong logIndex,
      CancellationToken ct = default)
   {
      var span = command.Span;
      byte[] reply;

      if (span.IsEmpty)
      {
         reply = RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Empty Raft lease command."));
         Volatile.Write(ref _lastAppliedIndex, logIndex);
         return ValueTask.FromResult<ReadOnlyMemory<byte>>(reply);
      }

      var reader = new ByteReader(span);
      var op = reader.ReadByte();

      switch (op)
      {
         case RaftLeaseWireProtocol.OpAcquire:
            reply = ApplyAcquire(ref reader);
            break;

         case RaftLeaseWireProtocol.OpRenew:
            reply = ApplyRenew(ref reader);
            break;

         case RaftLeaseWireProtocol.OpRelease:
            reply = ApplyRelease(ref reader);
            break;

         case RaftLeaseWireProtocol.OpForceRevoke:
            reply = ApplyForceRevoke(ref reader);
            break;

         case RaftLeaseWireProtocol.OpPurgeExpired:
            reply = ApplyPurge(ref reader);
            break;

         case RaftLeaseWireProtocol.OpUpgrade:
            reply = ApplyUpgrade(ref reader);
            break;

         case RaftLeaseWireProtocol.OpDowngrade:
            reply = ApplyDowngrade(ref reader);
            break;

         case RaftLeaseWireProtocol.OpRevokeByOwner:
            reply = ApplyRevokeByOwner(ref reader);
            break;

         default:
            reply = RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Unknown Raft lease opcode."));
            break;
      }

      Volatile.Write(ref _lastAppliedIndex, logIndex);
      return ValueTask.FromResult<ReadOnlyMemory<byte>>(reply);
   }

   /// <inheritdoc />
   public ValueTask<ReadOnlyMemory<byte>> TakeSnapshotAsync(CancellationToken ct = default)
   {
      var replicatedTicks = Interlocked.Read(ref _lastReplicatedUtcTicks);
      using var inner = _localStore.ExportBinarySnapshotAt(replicatedTicks > 0 ? replicatedTicks : -1L);

      var bytes = new byte[RaftSnapshotHeaderLength + inner.Length];
      BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(0, 4), RaftSnapshotMagic);
      bytes[4] = RaftSnapshotVersion;
      BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(5, 8), replicatedTicks);
      inner.Span.CopyTo(bytes.AsSpan(RaftSnapshotHeaderLength));

      return ValueTask.FromResult<ReadOnlyMemory<byte>>(bytes);
   }

   /// <inheritdoc />
   public ValueTask RestoreSnapshotAsync(
      ReadOnlyMemory<byte> snapshot,
      ulong lastIncludedIndex,
      ulong lastIncludedTerm,
      CancellationToken ct = default)
   {
      if (!snapshot.IsEmpty)
      {
         var span = snapshot.Span;

         if (span.Length >= RaftSnapshotHeaderLength
            && BinaryPrimitives.ReadUInt32LittleEndian(span) == RaftSnapshotMagic)
         {
            if (span[4] != RaftSnapshotVersion)
            {
               throw new InvalidOperationException($"Unsupported Raft lease snapshot version: {span[4]}.");
            }

            var savedTicks = BinaryPrimitives.ReadInt64LittleEndian(span.Slice(5, 8));

            if (!LeaseValidation.IsValidUtcTicks(savedTicks))
            {
               throw new InvalidOperationException("Raft lease snapshot contained an out-of-range replicated timestamp.");
            }

            var restored = _localStore.RestoreBinarySnapshot(span[RaftSnapshotHeaderLength..]);

            if (restored.Failed)
            {
               throw new InvalidOperationException($"Failed to restore Raft lease snapshot: {restored.Error}");
            }

            Interlocked.Exchange(ref _lastReplicatedUtcTicks, savedTicks);
         }
         else
         {
            var restored = _localStore.RestoreBinarySnapshot(span);

            if (restored.Failed)
            {
               throw new InvalidOperationException($"Failed to restore Raft lease snapshot: {restored.Error}");
            }

            Interlocked.Exchange(ref _lastReplicatedUtcTicks, 0L);
         }
      }

      Volatile.Write(ref _lastAppliedIndex, lastIncludedIndex);
      return ValueTask.CompletedTask;
   }

   /// <inheritdoc />
   public ValueTask DisposeAsync() => _localStore.DisposeAsync();

   private byte[] ApplyAcquire(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft acquire timestamp."));
      }

      var rawTicks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(rawTicks))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Raft acquire timestamp is out of UTC range."));
      }

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || reader.BytesRemaining < 1)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or invalid Raft acquire resource."));
      }

      var rawMode = reader.ReadByte();

      if (rawMode is < 1 or > 3)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Invalid Raft acquire mode."));
      }

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 12)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft acquire fields."));
      }

      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var maxConc = reader.ReadLittleEndian<int>();

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var metadata) || reader.BytesRemaining != 0)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed Raft acquire metadata."));
      }

      var effectiveTicks = AdvanceReplicatedTimestamp(rawTicks);
      var req = new LeaseAcquireRequest(resource, (LeaseMode)rawMode, ownerId, leaseId, ttl, maxConc, string.IsNullOrEmpty(metadata) ? null : metadata);
      var result = _localStore.TryAcquireAt(req, effectiveTicks);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeGrantReply(result.Success);
   }

   private byte[] ApplyRenew(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft renew timestamp."));
      }

      var rawTicks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(rawTicks))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Raft renew timestamp is out of UTC range."));
      }

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining != 16)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed Raft renew fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var effectiveTicks = AdvanceReplicatedTimestamp(rawTicks);

      var result = _localStore.RenewAt(resource, leaseId, token, ttl, effectiveTicks);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeLongReply(result.Success.UtcTicks);
   }

   private byte[] ApplyRelease(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft release timestamp."));
      }

      var rawTicks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(rawTicks))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Raft release timestamp is out of UTC range."));
      }

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining != 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed Raft release fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var effectiveTicks = AdvanceReplicatedTimestamp(rawTicks);
      var result = _localStore.ReleaseAt(resource, leaseId, token, effectiveTicks);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeOkReply();
   }

   private byte[] ApplyForceRevoke(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft revoke timestamp."));
      }

      var rawTicks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(rawTicks))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Raft revoke timestamp is out of UTC range."));
      }

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining != 0)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed Raft revoke fields."));
      }

      var effectiveTicks = AdvanceReplicatedTimestamp(rawTicks);
      var result = _localStore.ForceRevokeAt(resource, string.IsNullOrEmpty(leaseId) ? null : leaseId, effectiveTicks);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeLongReply(result.Success);
   }

   private byte[] ApplyPurge(ref ByteReader reader)
   {
      if (reader.BytesRemaining != 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed Raft purge timestamp."));
      }

      var rawTicks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(rawTicks))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Raft purge timestamp is out of UTC range."));
      }

      var effectiveTicks = AdvanceReplicatedTimestamp(rawTicks);
      var result = _localStore.PurgeExpiredAt(effectiveTicks);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeLongReply(result.Success);
   }

   private byte[] ApplyUpgrade(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft upgrade timestamp."));
      }

      var rawTicks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(rawTicks))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Raft upgrade timestamp is out of UTC range."));
      }

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining != 16)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed Raft upgrade fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var effectiveTicks = AdvanceReplicatedTimestamp(rawTicks);
      var result = _localStore.UpgradeAt(resource, leaseId, token, ttl, effectiveTicks);

      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeGrantReply(result.Success);
   }

   private byte[] ApplyDowngrade(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft downgrade timestamp."));
      }

      var rawTicks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(rawTicks))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Raft downgrade timestamp is out of UTC range."));
      }

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining != 16)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed Raft downgrade fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var effectiveTicks = AdvanceReplicatedTimestamp(rawTicks);
      var result = _localStore.DowngradeAt(resource, leaseId, token, ttl, effectiveTicks);

      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeGrantReply(result.Success);
   }

   private byte[] ApplyRevokeByOwner(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft revoke-by-owner timestamp."));
      }

      var rawTicks = reader.ReadLittleEndian<long>();

      if (!LeaseValidation.IsValidUtcTicks(rawTicks))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Raft revoke-by-owner timestamp is out of UTC range."));
      }

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId) || reader.BytesRemaining != 0)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed Raft revoke-by-owner payload."));
      }

      var effectiveTicks = AdvanceReplicatedTimestamp(rawTicks);
      var result = _localStore.RevokeByOwnerAt(ownerId, effectiveTicks);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeResourcesReply(result.Success);
   }

   private long AdvanceReplicatedTimestamp(long candidateTicks)
   {
      while (true)
      {
         var current = Interlocked.Read(ref _lastReplicatedUtcTicks);

         if (candidateTicks <= current)
         {
            return current;
         }

         if (Interlocked.CompareExchange(ref _lastReplicatedUtcTicks, candidateTicks, current) == current)
         {
            return candidateTicks;
         }
      }
   }
}
