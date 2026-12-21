using System.Globalization;
using System.Text;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Common.Interfaces;
using Beskar.Mqtt.Protocol.Enums;

namespace Beskar.Leases.Mqtt;

/// <summary>
/// Distributed <see cref="IWaitableLeaseStore"/> communicating with a remote <see cref="MqttLeaseCoordinator"/>
/// over <c>Beskar.Mqtt</c> v5 request-reply with zero-polling release push wakeups.
/// </summary>
public sealed class MqttLeaseStore : IWaitableLeaseStore
{
   private readonly IMqttClient _client;
   private readonly MqttLeaseOptions _options;
   private readonly MqttLeaseNotificationBus _releaseBus;
   private readonly string _replyTopic;
   private long _correlationSeq;
   private int _disposed;

   /// <summary>Initializes a new <see cref="MqttLeaseStore"/>.</summary>
   public MqttLeaseStore(
      IMqttClient client,
      MqttLeaseOptions? options = null,
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(client);

      var resolved = (options ?? new MqttLeaseOptions()).Clone();
      resolved.Validate();

      _client = client;
      _options = resolved;
      _releaseBus = new MqttLeaseNotificationBus(client, resolved, timeProvider);
      _replyTopic = $"{resolved.ReplyTopicPrefix}{Guid.NewGuid():N}";
   }

   /// <summary>Starts listening for zero-polling release push broadcasts.</summary>
   public ValueTask StartAsync(CancellationToken ct = default)
      => _releaseBus.StartAsync(ct);

   /// <inheritdoc />
   public async ValueTask<Result<LeaseGrant, LeaseError>> TryAcquireAsync(
      LeaseAcquireRequest request,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var validation = LeaseValidation.ValidateAcquireParameters(
         request.Resource,
         request.Mode,
         request.OwnerId,
         request.LeaseId,
         request.Ttl,
         request.MaxConcurrency,
         request.Metadata);

      if (validation.Failed)
      {
         return new(validation.Error);
      }

      var payload = MqttLeaseWireProtocol.EncodeAcquireRequest(request);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);
      return reply.Failed ? new(reply.Error) : MqttLeaseWireProtocol.DecodeGrantReply(reply.Success.Span);
   }

   /// <inheritdoc />
   public async ValueTask<Result<DateTimeOffset, LeaseError>> RenewAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      var payload = MqttLeaseWireProtocol.EncodeRenewRequest(resource, leaseId, fencingToken, ttl);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);

      if (reply.Failed)
      {
         return new(reply.Error);
      }

      var decoded = MqttLeaseWireProtocol.DecodeLongReply(reply.Success.Span);

      if (decoded.Failed)
      {
         return new(decoded.Error);
      }

      return LeaseValidation.IsValidUtcTicks(decoded.Success)
         ? new(new DateTimeOffset(decoded.Success, TimeSpan.Zero))
         : new(LeaseError.CorruptedData("MQTT lease renew reply contained out-of-range UTC ticks."));
   }

   /// <inheritdoc />
   public async ValueTask<VoidResult<LeaseError>> ReleaseAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var payload = MqttLeaseWireProtocol.EncodeReleaseRequest(resource, leaseId, fencingToken);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);
      return reply.Failed ? new(reply.Error) : MqttLeaseWireProtocol.DecodeVoidReply(reply.Success.Span);
   }

   /// <inheritdoc />
   public async ValueTask<Result<LeaseGrant, LeaseError>> UpgradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      var payload = MqttLeaseWireProtocol.EncodeUpgradeRequest(resource, leaseId, fencingToken, ttl);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);
      return reply.Failed ? new(reply.Error) : MqttLeaseWireProtocol.DecodeGrantReply(reply.Success.Span);
   }

   /// <inheritdoc />
   public async ValueTask<Result<LeaseGrant, LeaseError>> DowngradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      var payload = MqttLeaseWireProtocol.EncodeDowngradeRequest(resource, leaseId, fencingToken, ttl);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);
      return reply.Failed ? new(reply.Error) : MqttLeaseWireProtocol.DecodeGrantReply(reply.Success.Span);
   }

   /// <inheritdoc />
   public async ValueTask<Result<int, LeaseError>> ForceRevokeAsync(
      LeaseResource resource,
      string? leaseId = null,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var payload = MqttLeaseWireProtocol.EncodeForceRevokeRequest(resource, leaseId);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);

      if (reply.Failed)
      {
         return new(reply.Error);
      }

      var decoded = MqttLeaseWireProtocol.DecodeLongReply(reply.Success.Span);

      if (decoded.Failed)
      {
         return new(decoded.Error);
      }

      return decoded.Success is >= 0 and <= int.MaxValue
         ? new((int)decoded.Success)
         : new(LeaseError.CorruptedData("MQTT force revoke reply contained an out-of-range count."));
   }

   /// <inheritdoc />
   public async ValueTask<Result<IReadOnlyList<LeaseResource>, LeaseError>> RevokeByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ownerValidation = LeaseValidation.ValidateOwnerId(ownerId);

      if (ownerValidation.Failed)
      {
         return new(ownerValidation.Error);
      }

      var payload = MqttLeaseWireProtocol.EncodeRevokeByOwnerRequest(ownerId);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);
      return reply.Failed ? new(reply.Error) : MqttLeaseWireProtocol.DecodeResourcesReply(reply.Success.Span);
   }

   /// <inheritdoc />
   public async ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var payload = MqttLeaseWireProtocol.EncodeInspectRequest(resource);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);
      return reply.Failed ? new(reply.Error) : MqttLeaseWireProtocol.DecodeSnapshotsReply(reply.Success.Span);
   }

   /// <inheritdoc />
   public async ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var payload = MqttLeaseWireProtocol.EncodeListActiveRequest(kindFilter, scopePrefix);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);
      return reply.Failed ? new(reply.Error) : MqttLeaseWireProtocol.DecodeSnapshotsReply(reply.Success.Span);
   }

   /// <inheritdoc />
   public async ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ownerValidation = LeaseValidation.ValidateOwnerId(ownerId);

      if (ownerValidation.Failed)
      {
         return new(ownerValidation.Error);
      }

      var payload = MqttLeaseWireProtocol.EncodeListByOwnerRequest(ownerId);
      var reply = await SendCommandAsync(payload, ct).ConfigureAwait(false);
      return reply.Failed ? new(reply.Error) : MqttLeaseWireProtocol.DecodeSnapshotsReply(reply.Success.Span);
   }

   /// <inheritdoc />
   public async ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var reply = await SendCommandAsync(MqttLeaseWireProtocol.EncodePurgeRequest(), ct).ConfigureAwait(false);

      if (reply.Failed)
      {
         return new(reply.Error);
      }

      var decoded = MqttLeaseWireProtocol.DecodeLongReply(reply.Success.Span);

      if (decoded.Failed)
      {
         return new(decoded.Error);
      }

      return decoded.Success is >= 0 and <= int.MaxValue
         ? new((int)decoded.Success)
         : new(LeaseError.CorruptedData("MQTT purge reply contained an out-of-range count."));
   }

   /// <inheritdoc />
   public ValueTask<bool> WaitForReleaseAsync(
      LeaseResource resource,
      TimeSpan timeout,
      LeaseMode requestedMode = LeaseMode.Exclusive,
      CancellationToken ct = default)
      => Volatile.Read(ref _disposed) != 0
         ? ValueTask.FromResult(false)
         : _releaseBus.WaitForReleaseAsync(resource, timeout, ct);

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      await _releaseBus.DisposeAsync().ConfigureAwait(false);
   }

   private async ValueTask<Result<ReadOnlyMemory<byte>, LeaseError>> SendCommandAsync(byte[] payload, CancellationToken ct)
   {
      var seq = Interlocked.Increment(ref _correlationSeq);
      var correlationBytes = Encoding.ASCII.GetBytes($"lse-{seq.ToString(CultureInfo.InvariantCulture)}");

      var request = PublishOptions.Create()
         .WithTopic(_options.CommandTopic)
         .WithPayload(payload)
         .WithQualityOfService(QualityOfServiceType.AtLeastOnce)
         .WithResponseTopic(_replyTopic)
         .WithCorrelationData(correlationBytes)
         .Build();

      try
      {
         var response = await _client.RequestAsync(request, _options.RequestTimeout, ct).ConfigureAwait(false);

         if (response.Failed)
         {
            return new(LeaseError.StoreUnavailable($"MQTT lease request failed: {response.Error.Detail}"));
         }

         return new(response.Success.Payload);
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         return new(LeaseError.StoreUnavailable($"MQTT lease request failed: {ex.Message}"));
      }
   }
}
