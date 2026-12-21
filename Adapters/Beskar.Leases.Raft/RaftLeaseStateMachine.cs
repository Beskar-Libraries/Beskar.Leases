using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Storage;
using Beskar.Memory.Buffers;
using Beskar.Memory.Results;
using Beskar.Networking.Raft.StateMachine;

namespace Beskar.Leases.Raft;

/// <summary>
/// Deterministic <see cref="IRaftStateMachine"/> replicating exclusive locks, writer-fair reader-writer locks
/// with upgrade/downgrade, counting semaphores, bulk owner eviction, and strictly monotonic fencing tokens
/// across a <c>Beskar.Networking.Raft</c> cluster.
/// </summary>
public sealed class RaftLeaseStateMachine : IRaftStateMachine, IAsyncDisposable
{
   private readonly InMemoryLeaseStore _localStore;
   private ulong _lastAppliedIndex;

   /// <summary>Initializes a new <see cref="RaftLeaseStateMachine"/>.</summary>
   public RaftLeaseStateMachine(InMemoryLeaseStoreOptions? options = null, TimeProvider? timeProvider = null)
   {
      _localStore = new InMemoryLeaseStore(options, timeProvider);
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
      using var snapshot = _localStore.ExportBinarySnapshot();
      return ValueTask.FromResult<ReadOnlyMemory<byte>>(snapshot.Span.ToArray());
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
         var restored = _localStore.RestoreBinarySnapshot(snapshot.Span);

         if (restored.Failed)
         {
            throw new InvalidOperationException($"Failed to restore Raft lease snapshot: {restored.Error}");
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

      var nowTicks = reader.ReadLittleEndian<long>();

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || reader.BytesRemaining < 1)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft acquire resource."));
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

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var metadata))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft acquire metadata."));
      }

      var req = new LeaseAcquireRequest(resource, (LeaseMode)rawMode, ownerId, leaseId, ttl, maxConc, string.IsNullOrEmpty(metadata) ? null : metadata);
      var result = _localStore.TryAcquireAt(req, nowTicks);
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

      var nowTicks = reader.ReadLittleEndian<long>();

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 16)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft renew fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());

      var result = _localStore.RenewAt(resource, leaseId, token, ttl, nowTicks);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeLongReply(result.Success.UtcTicks);
   }

   private byte[] ApplyRelease(ref ByteReader reader)
   {
      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft release fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var result = _localStore.Release(resource, leaseId, token);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeOkReply();
   }

   private byte[] ApplyForceRevoke(ref ByteReader reader)
   {
      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft revoke fields."));
      }

      var result = _localStore.ForceRevoke(resource, string.IsNullOrEmpty(leaseId) ? null : leaseId);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeLongReply(result.Success);
   }

   private byte[] ApplyPurge(ref ByteReader reader)
   {
      if (reader.BytesRemaining < 8)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft purge timestamp."));
      }

      var nowTicks = reader.ReadLittleEndian<long>();
      var result = _localStore.PurgeExpiredAt(nowTicks);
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

      var nowTicks = reader.ReadLittleEndian<long>();

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 16)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft upgrade fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var result = _localStore.UpgradeAt(resource, leaseId, token, ttl, nowTicks);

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

      var nowTicks = reader.ReadLittleEndian<long>();

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 16)
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft downgrade fields."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var result = _localStore.DowngradeAt(resource, leaseId, token, ttl, nowTicks);

      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeGrantReply(result.Success);
   }

   private byte[] ApplyRevokeByOwner(ref ByteReader reader)
   {
      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId))
      {
         return RaftLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated Raft revoke-by-owner payload."));
      }

      var result = _localStore.RevokeByOwner(ownerId);
      return result.Failed
         ? RaftLeaseWireProtocol.EncodeErrorReply(result.Error)
         : RaftLeaseWireProtocol.EncodeResourcesReply(result.Success);
   }
}
