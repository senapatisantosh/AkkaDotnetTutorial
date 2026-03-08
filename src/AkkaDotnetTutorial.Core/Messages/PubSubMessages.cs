namespace AkkaDotnetTutorial.Core.Messages;

// ──────────────────────────────────────────────
// Pub/Sub Topic Messages
// Used for broadcasting across the actor system
// via Kafka / Redis channels.
// ──────────────────────────────────────────────

public sealed record PublishTelemetry(string Topic, string DeviceId, TelemetryReading Reading);

public sealed record PublishAlert(string Topic, DeviceAlert Alert);

public sealed record PublishCommand(string Topic, string DeviceId, DeviceCommand Command);

public sealed record SubscribeToTopic(string Topic);

public sealed record UnsubscribeFromTopic(string Topic);

public sealed record TopicMessage(string Topic, string Payload, DateTime ReceivedAt);

// ──────────────────────────────────────────────
// Pub/Sub Channel Conventions
// ──────────────────────────────────────────────

public static class PubSubTopics
{
    public const string TelemetryPrefix = "iot.telemetry";
    public const string AlertPrefix = "iot.alerts";
    public const string CommandPrefix = "iot.commands";

    public static string TelemetryTopic(string groupId) => $"{TelemetryPrefix}.{groupId}";
    public static string AlertTopic(string groupId) => $"{AlertPrefix}.{groupId}";
    public static string CommandTopic(string deviceId) => $"{CommandPrefix}.{deviceId}";
    public static string AllTelemetry => $"{TelemetryPrefix}.*";
    public static string AllAlerts => $"{AlertPrefix}.*";
}
