namespace Beskar.Leases.Mqtt;

/// <summary>
/// Topic and timeout configuration for <see cref="MqttLeaseNotificationBus"/>,
/// <see cref="MqttLeaseCoordinator"/>, and <see cref="MqttLeaseStore"/>.
/// </summary>
public sealed class MqttLeaseOptions
{
   /// <summary>Gets or sets the MQTT v5 request topic consumed by <see cref="MqttLeaseCoordinator"/>.</summary>
   public string CommandTopic { get; set; } = "beskar/leases/cmd";

   /// <summary>Gets or sets the MQTT v5 topic prefix used for zero-polling release notifications. Must end with <c>'/'</c>.</summary>
   public string ReleaseTopicPrefix { get; set; } = "beskar/leases/released/";

   /// <summary>Gets or sets the MQTT v5 reply topic prefix used by <see cref="MqttLeaseStore"/> clients. Must end with <c>'/'</c>.</summary>
   public string ReplyTopicPrefix { get; set; } = "beskar/leases/reply/";

   /// <summary>Gets or sets the per-request RPC timeout when communicating with <see cref="MqttLeaseCoordinator"/>.</summary>
   public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(5);

   internal void Validate()
   {
      ValidateTopic(CommandTopic, nameof(CommandTopic), requireTrailingSlash: false);
      ValidateTopic(ReleaseTopicPrefix, nameof(ReleaseTopicPrefix), requireTrailingSlash: true);
      ValidateTopic(ReplyTopicPrefix, nameof(ReplyTopicPrefix), requireTrailingSlash: true);

      if (RequestTimeout <= TimeSpan.Zero)
      {
         throw new ArgumentOutOfRangeException(nameof(RequestTimeout), "MQTT lease request timeout must be strictly positive.");
      }
   }

   internal MqttLeaseOptions Clone()
      => new()
      {
         CommandTopic = CommandTopic,
         ReleaseTopicPrefix = ReleaseTopicPrefix,
         ReplyTopicPrefix = ReplyTopicPrefix,
         RequestTimeout = RequestTimeout
      };

   internal static bool IsValidConcreteTopic(string? topic)
   {
      if (string.IsNullOrWhiteSpace(topic))
      {
         return false;
      }

      for (var i = 0; i < topic.Length; i++)
      {
         var ch = topic[i];

         if (ch == '#' || ch == '+' || ch < 0x20 || ch == 0x7F)
         {
            return false;
         }
      }

      return true;
   }

   private static void ValidateTopic(string topic, string paramName, bool requireTrailingSlash)
   {
      if (string.IsNullOrWhiteSpace(topic))
      {
         throw new ArgumentException("MQTT topic must not be empty.", paramName);
      }

      for (var i = 0; i < topic.Length; i++)
      {
         var ch = topic[i];

         if (ch == '#' || ch == '+' || ch < 0x20 || ch == 0x7F)
         {
            throw new ArgumentException($"MQTT topic '{topic}' must not contain wildcard or control characters.", paramName);
         }
      }

      if (requireTrailingSlash && !topic.EndsWith('/'))
      {
         throw new ArgumentException($"MQTT topic prefix '{topic}' must end with '/'.", paramName);
      }
   }
}
