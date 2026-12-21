using Beskar.Leases.DependencyInjection;
using Beskar.Mqtt.Common.Interfaces;

namespace Beskar.Leases.Mqtt;

/// <summary>
/// C# 14 builder extensions wiring <c>Beskar.Mqtt</c> v5 release wakeups or standalone MQTT lease coordination
/// into <see cref="LeaseBuilder"/>.
/// </summary>
public static class MqttLeaseBuilderExtensions
{
   extension(LeaseBuilder builder)
   {
      /// <summary>
      /// Attaches <see cref="MqttLeaseNotificationBus"/> for sub-millisecond cross-node release wakeups
      /// on top of any backing store (such as PostgreSQL, SQL Server, or SQLite).
      /// </summary>
      public LeaseBuilder UseMqttWakeups(IMqttClient client, Action<MqttLeaseOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(client);

         var options = new MqttLeaseOptions();
         configure?.Invoke(options);
         options.Validate();

         return builder.UseNotificationBus((_, clock) => new MqttLeaseNotificationBus(client, options, clock), ownsBus: true);
      }

      /// <summary>
      /// Configures <see cref="MqttLeaseStore"/> communicating with a <see cref="MqttLeaseCoordinator"/> over MQTT v5.
      /// </summary>
      public LeaseBuilder UseMqttCoordinatorStore(IMqttClient client, Action<MqttLeaseOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(client);

         var options = new MqttLeaseOptions();
         configure?.Invoke(options);
         options.Validate();

         return builder.UseStore((_, clock) => new MqttLeaseStore(client, options, clock), ownsStore: true);
      }
   }
}
