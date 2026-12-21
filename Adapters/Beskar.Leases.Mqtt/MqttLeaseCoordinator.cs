using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Storage;
using Beskar.Memory.Buffers;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Common.Handlers.Contexts;
using Beskar.Mqtt.Common.Interfaces;
using Beskar.Mqtt.Protocol.Enums;

namespace Beskar.Leases.Mqtt;

/// <summary>
/// Standalone or embeddable distributed lease coordinator running over <c>Beskar.Mqtt</c> v5 request-reply.
/// Processes exclusive, reader-writer upgrade/downgrade, counting semaphore, and owner revocation commands
/// atomically and broadcasts zero-polling release notifications to waiting cluster nodes.
/// </summary>
public sealed class MqttLeaseCoordinator : IAsyncDisposable
{
   private readonly IMqttClient _client;
   private readonly InMemoryLeaseStore _store;
   private readonly MqttLeaseOptions _options;
   private readonly TimeProvider _timeProvider;
   private IDisposable? _receiveSub;
   private int _disposed;

   /// <summary>Initializes a new <see cref="MqttLeaseCoordinator"/>.</summary>
   public MqttLeaseCoordinator(
      IMqttClient client,
      MqttLeaseOptions? options = null,
      InMemoryLeaseStoreOptions? storeOptions = null,
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(client);

      var resolved = options ?? new MqttLeaseOptions();
      resolved.Validate();

      _client = client;
      _options = resolved;
      _timeProvider = timeProvider ?? TimeProvider.System;
      _store = new InMemoryLeaseStore(storeOptions, _timeProvider);
   }

   /// <summary>Gets the current count of active lease holders managed by this coordinator.</summary>
   public int ActiveHolderCount => _store.ActiveHolderCount;

   /// <summary>Starts listening for incoming MQTT v5 lease commands on <see cref="MqttLeaseOptions.CommandTopic"/>.</summary>
   public async ValueTask StartAsync(CancellationToken ct = default)
   {
      _receiveSub = _client.AddMessageReceiveHandler(HandleCommandAsync);

      await _client.SubscribeAsync(SubscribeOptions.Create()
         .WithTopicFilter(_options.CommandTopic, QualityOfServiceType.AtLeastOnce)
         .Build(), ct).ConfigureAwait(false);
   }

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      _receiveSub?.Dispose();
      _receiveSub = null;
      await _store.DisposeAsync().ConfigureAwait(false);
   }

   private async ValueTask HandleCommandAsync(MessageReceiveContext ctx, CancellationToken ct)
   {
      if (!string.Equals(ctx.Message.Topic, _options.CommandTopic, StringComparison.Ordinal))
      {
         return;
      }

      var payload = ctx.Message.Payload.Span;

      if (payload.IsEmpty)
      {
         await RespondIfRequestedAsync(ctx, MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Empty MQTT lease command.")), ct).ConfigureAwait(false);
         return;
      }

      var reader = new ByteReader(payload);
      var op = reader.ReadByte();
      byte[] reply;
      LeaseResource? releasedResource = null;
      IReadOnlyList<LeaseResource>? releasedMany = null;

      switch (op)
      {
         case MqttLeaseWireProtocol.OpAcquire:
            reply = ExecuteAcquire(ref reader);
            break;

         case MqttLeaseWireProtocol.OpRenew:
            reply = ExecuteRenew(ref reader);
            break;

         case MqttLeaseWireProtocol.OpRelease:
            reply = ExecuteRelease(ref reader, out releasedResource);
            break;

         case MqttLeaseWireProtocol.OpForceRevoke:
            reply = ExecuteForceRevoke(ref reader, out releasedResource);
            break;

         case MqttLeaseWireProtocol.OpInspect:
            reply = await ExecuteInspectAsync(ctx.Message.Payload, ct).ConfigureAwait(false);
            break;

         case MqttLeaseWireProtocol.OpListActive:
            reply = await ExecuteListActiveAsync(ctx.Message.Payload, ct).ConfigureAwait(false);
            break;

         case MqttLeaseWireProtocol.OpPurgeExpired:
            var purged = _store.PurgeExpiredAt(_timeProvider.GetUtcNow().UtcTicks);
            reply = purged.Failed
               ? MqttLeaseWireProtocol.EncodeErrorReply(purged.Error)
               : MqttLeaseWireProtocol.EncodeLongReply(purged.Success);
            break;

         case MqttLeaseWireProtocol.OpUpgrade:
            reply = ExecuteUpgrade(ref reader);
            break;

         case MqttLeaseWireProtocol.OpDowngrade:
            reply = ExecuteDowngrade(ref reader, out releasedResource);
            break;

         case MqttLeaseWireProtocol.OpRevokeByOwner:
            reply = ExecuteRevokeByOwner(ref reader, out releasedMany);
            break;

         case MqttLeaseWireProtocol.OpListByOwner:
            reply = await ExecuteListByOwnerAsync(ctx.Message.Payload, ct).ConfigureAwait(false);
            break;

         default:
            reply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Unknown MQTT lease opcode."));
            break;
      }

      await RespondIfRequestedAsync(ctx, reply, ct).ConfigureAwait(false);

      if (releasedResource.HasValue)
      {
         await BroadcastReleaseAsync(releasedResource.Value, ct).ConfigureAwait(false);
      }

      if (releasedMany is not null)
      {
         for (var i = 0; i < releasedMany.Count; i++)
         {
            await BroadcastReleaseAsync(releasedMany[i], ct).ConfigureAwait(false);
         }
      }
   }

   private byte[] ExecuteAcquire(ref ByteReader reader)
   {
      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource) || reader.BytesRemaining < 1)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT acquire request."));
      }

      var rawMode = reader.ReadByte();

      if (rawMode is < 1 or > 3)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Invalid MQTT acquire mode."));
      }

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 12)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT acquire fields."));
      }

      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var maxConc = reader.ReadLittleEndian<int>();

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var meta))
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT acquire metadata."));
      }

      var req = new LeaseAcquireRequest(resource, (LeaseMode)rawMode, ownerId, leaseId, ttl, maxConc, string.IsNullOrEmpty(meta) ? null : meta);
      var result = _store.TryAcquire(req);
      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeGrantReply(result.Success);
   }

   private byte[] ExecuteRenew(ref ByteReader reader)
   {
      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 16)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT renew request."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var result = _store.RenewAt(resource, leaseId, token, ttl, _timeProvider.GetUtcNow().UtcTicks);

      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeLongReply(result.Success.UtcTicks);
   }

   private byte[] ExecuteRelease(ref ByteReader reader, out LeaseResource? releasedResource)
   {
      releasedResource = null;

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 8)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT release request."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var result = _store.Release(resource, leaseId, token);

      if (result.IsSuccess)
      {
         releasedResource = resource;
         return MqttLeaseWireProtocol.EncodeOkReply();
      }

      return MqttLeaseWireProtocol.EncodeErrorReply(result.Error);
   }

   private byte[] ExecuteForceRevoke(ref ByteReader reader, out LeaseResource? releasedResource)
   {
      releasedResource = null;

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId))
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT force revoke request."));
      }

      var result = _store.ForceRevoke(resource, string.IsNullOrEmpty(leaseId) ? null : leaseId);

      if (result.Failed)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(result.Error);
      }

      if (result.Success > 0)
      {
         releasedResource = resource;
      }

      return MqttLeaseWireProtocol.EncodeLongReply(result.Success);
   }

   private async ValueTask<byte[]> ExecuteInspectAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      var reader = new ByteReader(fullPayload.Span[1..]);

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource))
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT inspect request."));
      }

      var result = await _store.InspectAsync(resource, ct).ConfigureAwait(false);
      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeSnapshotsReply(result.Success);
   }

   private async ValueTask<byte[]> ExecuteListActiveAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      var reader = new ByteReader(fullPayload.Span[1..]);

      if (reader.BytesRemaining < 1)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT list request."));
      }

      var rawKind = reader.ReadByte();

      if (rawKind > 7)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Invalid resource kind filter in MQTT list request."));
      }

      LeaseResourceKind? kindFilter = rawKind == 0 ? null : (LeaseResourceKind)rawKind;

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var scopePrefix))
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT list scope prefix."));
      }

      var result = await _store.ListActiveAsync(kindFilter, string.IsNullOrEmpty(scopePrefix) ? null : scopePrefix, ct).ConfigureAwait(false);
      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeSnapshotsReply(result.Success);
   }

   private byte[] ExecuteUpgrade(ref ByteReader reader)
   {
      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 16)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT upgrade request."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var result = _store.UpgradeAt(resource, leaseId, token, ttl, _timeProvider.GetUtcNow().UtcTicks);

      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeGrantReply(result.Success);
   }

   private byte[] ExecuteDowngrade(ref ByteReader reader, out LeaseResource? releasedResource)
   {
      releasedResource = null;

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 16)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT downgrade request."));
      }

      var token = new FencingToken(reader.ReadLittleEndian<ulong>());
      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var result = _store.DowngradeAt(resource, leaseId, token, ttl, _timeProvider.GetUtcNow().UtcTicks);

      if (result.Failed)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(result.Error);
      }

      releasedResource = resource;
      return MqttLeaseWireProtocol.EncodeGrantReply(result.Success);
   }

   private byte[] ExecuteRevokeByOwner(ref ByteReader reader, out IReadOnlyList<LeaseResource>? affectedResources)
   {
      affectedResources = null;

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId))
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT revoke-by-owner request."));
      }

      var result = _store.RevokeByOwner(ownerId);

      if (result.Failed)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(result.Error);
      }

      if (result.Success.Count > 0)
      {
         affectedResources = result.Success;
      }

      return MqttLeaseWireProtocol.EncodeResourcesReply(result.Success);
   }

   private async ValueTask<byte[]> ExecuteListByOwnerAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      var reader = new ByteReader(fullPayload.Span[1..]);

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId))
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT list-by-owner request."));
      }

      var result = await _store.ListByOwnerAsync(ownerId, ct).ConfigureAwait(false);
      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeSnapshotsReply(result.Success);
   }

   private async ValueTask BroadcastReleaseAsync(LeaseResource resource, CancellationToken ct)
   {
      var releaseTopic = MqttLeaseWireProtocol.BuildReleaseTopic(_options.ReleaseTopicPrefix, resource);
      var broadcast = PublishOptions.Create()
         .WithTopic(releaseTopic)
         .WithPayload(ReadOnlyMemory<byte>.Empty)
         .WithQualityOfService(QualityOfServiceType.AtMostOnce)
         .Build();

      await _client.PublishAsync(broadcast, ct).ConfigureAwait(false);
   }

   private static async ValueTask RespondIfRequestedAsync(MessageReceiveContext ctx, byte[] reply, CancellationToken ct)
   {
      if (!string.IsNullOrEmpty(ctx.Message.ResponseTopic))
      {
         await ctx.RespondAsync(reply, QualityOfServiceType.AtMostOnce, ct).ConfigureAwait(false);
      }
   }
}
