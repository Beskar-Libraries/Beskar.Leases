using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Mqtt.Common.Builders.Publishing;
using Beskar.Mqtt.Common.Builders.Subscribing;
using Beskar.Mqtt.Common.Interfaces;
using Beskar.Mqtt.Protocol.Enums;

namespace Beskar.Leases.Mqtt;

/// <summary>
/// Cross-node <see cref="ILeaseNotificationBus"/> built on <c>Beskar.Mqtt</c> v5 that eliminates
/// database polling by broadcasting lightweight release notifications to waiting cluster nodes.
/// </summary>
public sealed class MqttLeaseNotificationBus : ILeaseNotificationBus
{
   private readonly IMqttClient _client;
   private readonly MqttLeaseOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly Lock _waiterGate = new();
   private readonly Dictionary<string, MqttReleaseWaiterEntry> _waiters = new(StringComparer.Ordinal);
   private readonly SemaphoreSlim _startGate = new(1, 1);
   private readonly IDisposable _disconnectSub;
   private IDisposable? _receiveSub;
   private volatile bool _started;
   private int _disposed;

   /// <summary>Initializes a new <see cref="MqttLeaseNotificationBus"/>.</summary>
   public MqttLeaseNotificationBus(
      IMqttClient client,
      MqttLeaseOptions? options = null,
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(client);

      var resolved = (options ?? new MqttLeaseOptions()).Clone();
      resolved.Validate();

      _client = client;
      _options = resolved;
      _timeProvider = timeProvider ?? TimeProvider.System;
      _disconnectSub = _client.AddDisconnectedHandler((_, _) =>
      {
         _started = false;
         return ValueTask.CompletedTask;
      });
   }

   internal int PendingWaiterCount
   {
      get
      {
         lock (_waiterGate)
         {
            return _waiters.Count;
         }
      }
   }

   /// <summary>Subscribes the underlying MQTT client to release notification topics.</summary>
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
         _receiveSub = _client.AddMessageReceiveHandler((ctx, _) =>
         {
            var topic = ctx.Message.Topic;

            if (topic.StartsWith(_options.ReleaseTopicPrefix, StringComparison.Ordinal))
            {
               MqttReleaseWaiterEntry? entry;

               lock (_waiterGate)
               {
                  _waiters.Remove(topic, out entry);
               }

               entry?.Signal.TrySetResult(true);
            }

            return ValueTask.CompletedTask;
         });

         try
         {
            var subResult = await _client.SubscribeAsync(SubscribeOptions.Create()
               .WithTopicFilter($"{_options.ReleaseTopicPrefix}#", QualityOfServiceType.AtMostOnce)
               .Build(), ct).ConfigureAwait(false);

            if (subResult.Failed)
            {
               throw new InvalidOperationException($"Failed to subscribe to MQTT lease release notifications: {subResult.Error.Detail}");
            }

            var subscriptions = subResult.Success.Subscriptions;

            if (subscriptions.Count == 0)
            {
               throw new InvalidOperationException("MQTT broker returned no subscription acknowledgement for lease release notifications.");
            }

            for (var i = 0; i < subscriptions.Count; i++)
            {
               if ((byte)subscriptions[i].ReasonCode >= 0x80)
               {
                  throw new InvalidOperationException($"MQTT broker rejected lease release notification subscription with reason code {subscriptions[i].ReasonCode}.");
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
               throw new InvalidOperationException("MQTT client disconnected while subscribing to lease release notifications.");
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
   public async ValueTask PublishReleasedAsync(LeaseResource resource, CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      var topic = MqttLeaseWireProtocol.BuildReleaseTopic(_options.ReleaseTopicPrefix, resource);
      var pub = PublishOptions.Create()
         .WithTopic(topic)
         .WithPayload(ReadOnlyMemory<byte>.Empty)
         .WithQualityOfService(QualityOfServiceType.AtMostOnce)
         .Build();

      await _client.PublishAsync(pub, ct).ConfigureAwait(false);
   }

   /// <inheritdoc />
   public async ValueTask<bool> WaitForReleaseAsync(LeaseResource resource, TimeSpan timeout, CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0 || timeout <= TimeSpan.Zero)
      {
         return false;
      }

      if (!_started)
      {
         try
         {
            await StartAsync(ct).ConfigureAwait(false);
         }
         catch (Exception) when (!ct.IsCancellationRequested)
         {
            return false;
         }
      }

      var topic = MqttLeaseWireProtocol.BuildReleaseTopic(_options.ReleaseTopicPrefix, resource);
      MqttReleaseWaiterEntry entry;

      lock (_waiterGate)
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return false;
         }

         if (!_waiters.TryGetValue(topic, out entry!))
         {
            entry = new MqttReleaseWaiterEntry();
            _waiters[topic] = entry;
         }

         entry.ActiveWaiters++;
      }

      try
      {
         return await entry.Signal.Task.WaitAsync(timeout, _timeProvider, ct).ConfigureAwait(false);
      }
      catch (TimeoutException)
      {
         return false;
      }
      finally
      {
         lock (_waiterGate)
         {
            entry.ActiveWaiters--;

            if (entry.ActiveWaiters == 0
               && _waiters.TryGetValue(topic, out var current)
               && ReferenceEquals(current, entry))
            {
               _waiters.Remove(topic);
            }
         }
      }
   }

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      List<MqttReleaseWaiterEntry>? pending = null;

      lock (_waiterGate)
      {
         if (_waiters.Count > 0)
         {
            pending = [.. _waiters.Values];
            _waiters.Clear();
         }
      }

      if (pending is not null)
      {
         for (var i = 0; i < pending.Count; i++)
         {
            pending[i].Signal.TrySetResult(false);
         }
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
   }
}
