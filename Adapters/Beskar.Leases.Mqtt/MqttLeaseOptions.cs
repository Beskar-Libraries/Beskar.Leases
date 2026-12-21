namespace Beskar.Leases.Mqtt;

/// <summary>
/// Topic and timeout configuration for <see cref="MqttLeaseNotificationBus"/>,
/// <see cref="MqttLeaseCoordinator"/>, and <see cref="MqttLeaseStore"/>.
/// </summary>
public sealed class MqttLeaseOptions
{
   /// <summary>Gets or sets the MQTT v5 request topic consumed by <see cref="MqttLeaseCoordinator"/>.</summary>
   public string CommandTopic { get; set; } = "beskar/leases/cmd";

   /// <summary>Gets or sets the MQTT v5 topic prefix used for zero-polling release notifications.</summary>
   public string ReleaseTopicPrefix { get; set; } = "beskar/leases/released/";

   /// <summary>Gets or sets the MQTT v5 reply topic prefix used by <see cref="MqttLeaseStore"/> clients.</summary>
   public string ReplyTopicPrefix { get; set; } = "beskar/leases/reply/";

   /// <summary>Gets or sets the per-request RPC timeout when communicating with <see cref="MqttLeaseCoordinator"/>.</summary>
   public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(5);

   internal void Validate()
   {
      ValidateTopic(CommandTopic, nameof(CommandTopic));
      ValidateTopic(ReleaseTopicPrefix, nameof(ReleaseTopicPrefix));
      ValidateTopic(ReplyTopicPrefix, nameof(ReplyTopicPrefix));

      if (RequestTimeout <= TimeSpan.Zero)
      {
         throw new ArgumentOutOfRangeException(nameof(RequestTimeout), "MQTT lease request timeout must be strictly positive.");
      }
   }

   private static void ValidateTopic(string topic, string paramName)
   {
      if (string.IsNullOrWhiteSpace(topic))
      {
         throw new ArgumentException("MQTT topic must not be empty.", paramName);
      }

      for (var i = 0; i < topic.Length; i++)
      {
         var ch = topic[i];

         if (ch == '#' || ch == '+' || ch == '\0')
         {
            throw new ArgumentException($"MQTT topic '{topic}' must not contain wildcard or null characters.", paramName);
         }
      }
   }
}
