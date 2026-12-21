using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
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
   private readonly ILeaseStore _store;
   private readonly InMemoryLeaseStore? _inMemoryStore;
   private readonly bool _ownsStore;
   private readonly MqttLeaseOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly SemaphoreSlim _startGate = new(1, 1);
   private readonly IDisposable _disconnectSub;
   private IDisposable? _receiveSub;
   private volatile bool _started;
   private int _disposed;

   /// <summary>Initializes a new <see cref="MqttLeaseCoordinator"/> backed by an owned <see cref="InMemoryLeaseStore"/>.</summary>
   public MqttLeaseCoordinator(
      IMqttClient client,
      MqttLeaseOptions? options = null,
      InMemoryLeaseStoreOptions? storeOptions = null,
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(client);

      var resolved = (options ?? new MqttLeaseOptions()).Clone();
      resolved.Validate();

      _client = client;
      _options = resolved;
      _timeProvider = timeProvider ?? TimeProvider.System;
      _inMemoryStore = new InMemoryLeaseStore(storeOptions, _timeProvider);
      _store = _inMemoryStore;
      _ownsStore = true;
      _disconnectSub = _client.AddDisconnectedHandler((_, _) =>
      {
         _started = false;
         return ValueTask.CompletedTask;
      });
   }

   /// <summary>Initializes a new <see cref="MqttLeaseCoordinator"/> backed by a caller-supplied <see cref="ILeaseStore"/>.</summary>
   public MqttLeaseCoordinator(
      IMqttClient client,
      ILeaseStore store,
      MqttLeaseOptions? options = null,
      bool ownsStore = false)
   {
      ArgumentNullException.ThrowIfNull(client);
      ArgumentNullException.ThrowIfNull(store);

      var resolved = (options ?? new MqttLeaseOptions()).Clone();
      resolved.Validate();

      _client = client;
      _store = store;
      _inMemoryStore = null;
      _ownsStore = ownsStore;
      _options = resolved;
      _timeProvider = TimeProvider.System;
      _disconnectSub = _client.AddDisconnectedHandler((_, _) =>
      {
         _started = false;
         return ValueTask.CompletedTask;
      });
   }

   /// <summary>Gets the current count of active lease holders when backed by an <see cref="InMemoryLeaseStore"/>, or <c>-1</c> for external stores.</summary>
   public int ActiveHolderCount => _store is InMemoryLeaseStore mem ? mem.ActiveHolderCount : -1;

   /// <summary>Starts listening for incoming MQTT v5 lease commands on <see cref="MqttLeaseOptions.CommandTopic"/>.</summary>
   public async ValueTask StartAsync(CancellationToken ct = default)
   {
      if (_started || Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      await _startGate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (_started || Volatile.Read(ref _disposed) != 0)
         {
            return;
         }

         _receiveSub?.Dispose();
         _receiveSub = _client.AddMessageReceiveHandler(HandleCommandAsync);

         try
         {
            var subResult = await _client.SubscribeAsync(SubscribeOptions.Create()
               .WithTopicFilter(_options.CommandTopic, QualityOfServiceType.AtLeastOnce)
               .Build(), ct).ConfigureAwait(false);

            if (subResult.Failed)
            {
               throw new InvalidOperationException($"Failed to subscribe to MQTT lease command topic '{_options.CommandTopic}': {subResult.Error.Detail}");
            }

            var subscriptions = subResult.Success.Subscriptions;

            if (subscriptions.Count == 0)
            {
               throw new InvalidOperationException($"MQTT broker returned no subscription acknowledgement for lease command topic '{_options.CommandTopic}'.");
            }

            for (var i = 0; i < subscriptions.Count; i++)
            {
               if ((byte)subscriptions[i].ReasonCode >= 0x80)
               {
                  throw new InvalidOperationException($"MQTT broker rejected lease command subscription with reason code {subscriptions[i].ReasonCode}.");
               }
            }

            if (Volatile.Read(ref _disposed) != 0)
            {
               _receiveSub?.Dispose();
               _receiveSub = null;
               return;
            }

            if (!_client.IsConnected)
            {
               throw new InvalidOperationException("MQTT client disconnected while subscribing to lease command topic.");
            }

            _started = true;
         }
         catch
         {
            _receiveSub?.Dispose();
            _receiveSub = null;
            _started = false;
            throw;
         }
      }
      finally
      {
         _startGate.Release();
      }
   }

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      await _startGate.WaitAsync().ConfigureAwait(false);

      try
      {
         _disconnectSub.Dispose();
         _receiveSub?.Dispose();
         _receiveSub = null;
         _started = false;
      }
      finally
      {
         _startGate.Release();
      }

      if (_ownsStore)
      {
         await _store.DisposeAsync().ConfigureAwait(false);
      }
   }

   private async ValueTask HandleCommandAsync(MessageReceiveContext ctx, CancellationToken ct)
   {
      if (Volatile.Read(ref _disposed) != 0
         || !string.Equals(ctx.Message.Topic, _options.CommandTopic, StringComparison.Ordinal))
      {
         return;
      }

      try
      {
         var fullPayload = ctx.Message.Payload;

         if (fullPayload.IsEmpty)
         {
            await RespondIfRequestedAsync(ctx, MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Empty MQTT lease command.")), ct).ConfigureAwait(false);
            return;
         }

         var op = fullPayload.Span[0];
         byte[] reply;
         LeaseResource? releasedResource = null;
         IReadOnlyList<LeaseResource>? releasedMany = null;

         switch (op)
         {
            case MqttLeaseWireProtocol.OpAcquire:
               reply = await ExecuteAcquireAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpRenew:
               reply = await ExecuteRenewAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpRelease:
               (reply, releasedResource) = await ExecuteReleaseAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpForceRevoke:
               (reply, releasedResource) = await ExecuteForceRevokeAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpInspect:
               reply = await ExecuteInspectAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpListActive:
               reply = await ExecuteListActiveAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpPurgeExpired:
               reply = await ExecutePurgeExpiredAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpUpgrade:
               reply = await ExecuteUpgradeAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpDowngrade:
               (reply, releasedResource) = await ExecuteDowngradeAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpRevokeByOwner:
               (reply, releasedMany) = await ExecuteRevokeByOwnerAsync(fullPayload, ct).ConfigureAwait(false);
               break;

            case MqttLeaseWireProtocol.OpListByOwner:
               reply = await ExecuteListByOwnerAsync(fullPayload, ct).ConfigureAwait(false);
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
      catch (OperationCanceledException)
      {
         // ignored
      }
      catch (Exception)
      {
         // ignored
      }
   }

   private async ValueTask<byte[]> ExecuteAcquireAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeAcquireRequest(fullPayload.Span[1..], out var req, out var errorReply))
      {
         return errorReply;
      }

      var validation = LeaseValidation.ValidateAcquireParameters(
         req.Resource,
         req.Mode,
         req.OwnerId,
         req.LeaseId,
         req.Ttl,
         req.MaxConcurrency,
         req.Metadata);

      if (validation.Failed)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(validation.Error);
      }

      if (_inMemoryStore is not null)
      {
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

         if (_inMemoryStore.TryGetActiveGrant(req.Resource, req.LeaseId, req.OwnerId, req.Mode, nowTicks, out var existing))
         {
            return MqttLeaseWireProtocol.EncodeGrantReply(existing);
         }

         var result = _inMemoryStore.TryAcquireAt(req, nowTicks);

         if (result.Failed
            && result.Error.Code == LeaseErrorCode.AlreadyHeld
            && _inMemoryStore.TryGetActiveGrant(req.Resource, req.LeaseId, req.OwnerId, req.Mode, nowTicks, out var raced))
         {
            return MqttLeaseWireProtocol.EncodeGrantReply(raced);
         }

         return result.Failed
            ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
            : MqttLeaseWireProtocol.EncodeGrantReply(result.Success);
      }

      var existingGrant = await TryFindActiveGrantAsync(req.Resource, req.LeaseId, req.OwnerId, req.Mode, ct).ConfigureAwait(false);

      if (existingGrant.HasValue)
      {
         return MqttLeaseWireProtocol.EncodeGrantReply(existingGrant.Value);
      }

      var acquired = await _store.TryAcquireAsync(req, ct).ConfigureAwait(false);

      if (acquired.Failed && acquired.Error.Code == LeaseErrorCode.AlreadyHeld)
      {
         var racedGrant = await TryFindActiveGrantAsync(req.Resource, req.LeaseId, req.OwnerId, req.Mode, ct).ConfigureAwait(false);

         if (racedGrant.HasValue)
         {
            return MqttLeaseWireProtocol.EncodeGrantReply(racedGrant.Value);
         }
      }

      return acquired.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(acquired.Error)
         : MqttLeaseWireProtocol.EncodeGrantReply(acquired.Success);
   }

   private async ValueTask<byte[]> ExecuteRenewAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeLeaseTokenTtl(fullPayload.Span[1..], "renew", out var resource, out var leaseId, out var token, out var ttl, out var errorReply))
      {
         return errorReply;
      }

      var result = _inMemoryStore is not null
         ? _inMemoryStore.RenewAt(resource, leaseId, token, ttl, _timeProvider.GetUtcNow().UtcTicks)
         : await _store.RenewAsync(resource, leaseId, token, ttl, ct).ConfigureAwait(false);

      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeLongReply(result.Success.UtcTicks);
   }

   private async ValueTask<(byte[] Reply, LeaseResource? ReleasedResource)> ExecuteReleaseAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeRelease(fullPayload.Span[1..], out var resource, out var leaseId, out var token, out var errorReply))
      {
         return (errorReply, null);
      }

      var result = _inMemoryStore is not null
         ? _inMemoryStore.Release(resource, leaseId, token)
         : await _store.ReleaseAsync(resource, leaseId, token, ct).ConfigureAwait(false);

      if (result.IsSuccess)
      {
         return (MqttLeaseWireProtocol.EncodeOkReply(), resource);
      }

      return (MqttLeaseWireProtocol.EncodeErrorReply(result.Error), null);
   }

   private async ValueTask<(byte[] Reply, LeaseResource? ReleasedResource)> ExecuteForceRevokeAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeForceRevoke(fullPayload.Span[1..], out var resource, out var leaseId, out var errorReply))
      {
         return (errorReply, null);
      }

      var normalizedLeaseId = string.IsNullOrEmpty(leaseId) ? null : leaseId;
      var result = _inMemoryStore is not null
         ? await _inMemoryStore.ForceRevokeAsync(resource, normalizedLeaseId, ct)
         : await _store.ForceRevokeAsync(resource, normalizedLeaseId, ct).ConfigureAwait(false);

      if (result.Failed)
      {
         return (MqttLeaseWireProtocol.EncodeErrorReply(result.Error), null);
      }

      LeaseResource? released = result.Success > 0 ? resource : null;
      return (MqttLeaseWireProtocol.EncodeLongReply(result.Success), released);
   }

   private async ValueTask<byte[]> ExecuteInspectAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeResourceOnly(fullPayload.Span[1..], "inspect", out var resource, out var errorReply))
      {
         return errorReply;
      }

      var result = await _store.InspectAsync(resource, ct).ConfigureAwait(false);
      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeSnapshotsReply(result.Success);
   }

   private async ValueTask<byte[]> ExecuteListActiveAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeListActive(fullPayload.Span[1..], out var kindFilter, out var scopePrefix, out var errorReply))
      {
         return errorReply;
      }

      var result = await _store.ListActiveAsync(kindFilter, scopePrefix, ct).ConfigureAwait(false);
      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeSnapshotsReply(result.Success);
   }

   private async ValueTask<byte[]> ExecutePurgeExpiredAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (fullPayload.Length != 1)
      {
         return MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Unexpected trailing bytes in MQTT purge request."));
      }

      var purged = _inMemoryStore?.PurgeExpiredAt(_timeProvider.GetUtcNow().UtcTicks) ?? await _store.PurgeExpiredAsync(ct).ConfigureAwait(false);

      return purged.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(purged.Error)
         : MqttLeaseWireProtocol.EncodeLongReply(purged.Success);
   }

   private async ValueTask<byte[]> ExecuteUpgradeAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeLeaseTokenTtl(fullPayload.Span[1..], "upgrade", out var resource, out var leaseId, out var token, out var ttl, out var errorReply))
      {
         return errorReply;
      }

      var result = _inMemoryStore?.UpgradeAt(resource, leaseId, token, ttl, _timeProvider.GetUtcNow().UtcTicks) ?? await _store.UpgradeAsync(resource, leaseId, token, ttl, ct).ConfigureAwait(false);

      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeGrantReply(result.Success);
   }

   private async ValueTask<(byte[] Reply, LeaseResource? ReleasedResource)> ExecuteDowngradeAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeLeaseTokenTtl(fullPayload.Span[1..], "downgrade", out var resource, out var leaseId, out var token, out var ttl, out var errorReply))
      {
         return (errorReply, null);
      }

      var result = _inMemoryStore?.DowngradeAt(resource, leaseId, token, ttl, _timeProvider.GetUtcNow().UtcTicks) ?? await _store.DowngradeAsync(resource, leaseId, token, ttl, ct).ConfigureAwait(false);

      if (result.Failed)
      {
         return (MqttLeaseWireProtocol.EncodeErrorReply(result.Error), null);
      }

      return (MqttLeaseWireProtocol.EncodeGrantReply(result.Success), resource);
   }

   private async ValueTask<(byte[] Reply, IReadOnlyList<LeaseResource>? AffectedResources)> ExecuteRevokeByOwnerAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeOwnerOnly(fullPayload.Span[1..], "revoke-by-owner", out var ownerId, out var errorReply))
      {
         return (errorReply, null);
      }

      var result = _inMemoryStore is not null
         ? await _inMemoryStore.RevokeByOwnerAsync(ownerId, ct)
         : await _store.RevokeByOwnerAsync(ownerId, ct).ConfigureAwait(false);

      if (result.Failed)
      {
         return (MqttLeaseWireProtocol.EncodeErrorReply(result.Error), null);
      }

      var affected = result.Success.Count > 0 ? result.Success : null;
      return (MqttLeaseWireProtocol.EncodeResourcesReply(result.Success), affected);
   }

   private async ValueTask<byte[]> ExecuteListByOwnerAsync(ReadOnlyMemory<byte> fullPayload, CancellationToken ct)
   {
      if (!TryDecodeOwnerOnly(fullPayload.Span[1..], "list-by-owner", out var ownerId, out var errorReply))
      {
         return errorReply;
      }

      var result = await _store.ListByOwnerAsync(ownerId, ct).ConfigureAwait(false);
      return result.Failed
         ? MqttLeaseWireProtocol.EncodeErrorReply(result.Error)
         : MqttLeaseWireProtocol.EncodeSnapshotsReply(result.Success);
   }

   private async ValueTask<LeaseGrant?> TryFindActiveGrantAsync(
      LeaseResource resource,
      string leaseId,
      string ownerId,
      LeaseMode mode,
      CancellationToken ct)
   {
      var inspected = await _store.InspectAsync(resource, ct).ConfigureAwait(false);

      if (inspected.Failed)
      {
         return null;
      }

      var holders = inspected.Success;

      for (var i = 0; i < holders.Count; i++)
      {
         var holder = holders[i];

         if (string.Equals(holder.LeaseId, leaseId, StringComparison.Ordinal)
            && string.Equals(holder.OwnerId, ownerId, StringComparison.Ordinal)
            && holder.Mode == mode)
         {
            return new LeaseGrant(
               holder.Resource,
               holder.Mode,
               holder.OwnerId,
               holder.LeaseId,
               holder.FencingToken,
               holder.AcquiredAtUtc,
               holder.ExpiresAtUtc,
               holders.Count,
               holder.MaxConcurrency);
         }
      }

      return null;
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

   private async ValueTask RespondIfRequestedAsync(MessageReceiveContext ctx, byte[] reply, CancellationToken ct)
   {
      var responseTopic = ctx.Message.ResponseTopic;

      if (!IsAllowedResponseTopic(responseTopic))
      {
         return;
      }

      await ctx.RespondAsync(reply, QualityOfServiceType.AtMostOnce, ct).ConfigureAwait(false);
   }

   private bool IsAllowedResponseTopic(string? responseTopic)
      => MqttLeaseOptions.IsValidConcreteTopic(responseTopic)
         && responseTopic!.StartsWith(_options.ReplyTopicPrefix, StringComparison.Ordinal)
         && responseTopic.Length > _options.ReplyTopicPrefix.Length;

   private static bool TryDecodeAcquireRequest(ReadOnlySpan<byte> body, out LeaseAcquireRequest request, out byte[] errorReply)
   {
      request = default!;
      errorReply = [];
      var reader = new ByteReader(body);

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out var resource) || reader.BytesRemaining < 1)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or invalid MQTT acquire request."));
         return false;
      }

      var rawMode = reader.ReadByte();

      if (rawMode is < 1 or > 3)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Invalid MQTT acquire mode."));
         return false;
      }

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var ownerId)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out var leaseId)
         || reader.BytesRemaining < 12)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT acquire fields."));
         return false;
      }

      var ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      var maxConc = reader.ReadLittleEndian<int>();

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var meta) || reader.BytesRemaining != 0)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed MQTT acquire metadata."));
         return false;
      }

      request = new LeaseAcquireRequest(resource, (LeaseMode)rawMode, ownerId, leaseId, ttl, maxConc, string.IsNullOrEmpty(meta) ? null : meta);
      return true;
   }

   private static bool TryDecodeLeaseTokenTtl(
      ReadOnlySpan<byte> body,
      string operation,
      out LeaseResource resource,
      out string leaseId,
      out FencingToken token,
      out TimeSpan ttl,
      out byte[] errorReply)
   {
      resource = default;
      leaseId = string.Empty;
      token = default;
      ttl = TimeSpan.Zero;
      errorReply = [];

      var reader = new ByteReader(body);

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out leaseId)
         || reader.BytesRemaining != 16)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData($"Truncated or malformed MQTT {operation} request."));
         return false;
      }

      token = new FencingToken(reader.ReadLittleEndian<ulong>());
      ttl = TimeSpan.FromTicks(reader.ReadLittleEndian<long>());
      return true;
   }

   private static bool TryDecodeRelease(
      ReadOnlySpan<byte> body,
      out LeaseResource resource,
      out string leaseId,
      out FencingToken token,
      out byte[] errorReply)
   {
      resource = default;
      leaseId = string.Empty;
      token = default;
      errorReply = [];
      var reader = new ByteReader(body);

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out leaseId)
         || reader.BytesRemaining != 8)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed MQTT release request."));
         return false;
      }

      token = new FencingToken(reader.ReadLittleEndian<ulong>());
      return true;
   }

   private static bool TryDecodeForceRevoke(
      ReadOnlySpan<byte> body,
      out LeaseResource resource,
      out string leaseId,
      out byte[] errorReply)
   {
      resource = default;
      leaseId = string.Empty;
      errorReply = [];
      var reader = new ByteReader(body);

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out resource)
         || !LeaseBinaryCodec.TryReadUtf8String(ref reader, out leaseId)
         || reader.BytesRemaining != 0)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed MQTT force revoke request."));
         return false;
      }

      return true;
   }

   private static bool TryDecodeResourceOnly(
      ReadOnlySpan<byte> body,
      string operation,
      out LeaseResource resource,
      out byte[] errorReply)
   {
      resource = default;
      errorReply = [];
      var reader = new ByteReader(body);

      if (!LeaseBinaryCodec.TryReadResource(ref reader, out resource) || reader.BytesRemaining != 0)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData($"Truncated or malformed MQTT {operation} request."));
         return false;
      }

      return true;
   }

   private static bool TryDecodeListActive(
      ReadOnlySpan<byte> body,
      out LeaseResourceKind? kindFilter,
      out string? scopePrefix,
      out byte[] errorReply)
   {
      kindFilter = null;
      scopePrefix = null;
      errorReply = [];
      var reader = new ByteReader(body);

      if (reader.BytesRemaining < 1)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated MQTT list request."));
         return false;
      }

      var rawKind = reader.ReadByte();

      if (rawKind > 7)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Invalid resource kind filter in MQTT list request."));
         return false;
      }

      kindFilter = rawKind == 0 ? null : (LeaseResourceKind)rawKind;

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out var rawScope) || reader.BytesRemaining != 0)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData("Truncated or malformed MQTT list scope prefix."));
         return false;
      }

      scopePrefix = string.IsNullOrEmpty(rawScope) ? null : rawScope;
      return true;
   }

   private static bool TryDecodeOwnerOnly(
      ReadOnlySpan<byte> body,
      string operation,
      out string ownerId,
      out byte[] errorReply)
   {
      ownerId = string.Empty;
      errorReply = [];
      var reader = new ByteReader(body);

      if (!LeaseBinaryCodec.TryReadUtf8String(ref reader, out ownerId) || reader.BytesRemaining != 0)
      {
         errorReply = MqttLeaseWireProtocol.EncodeErrorReply(LeaseError.CorruptedData($"Truncated or malformed MQTT {operation} request."));
         return false;
      }

      return true;
   }
}
