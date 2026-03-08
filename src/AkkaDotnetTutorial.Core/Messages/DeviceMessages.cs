namespace AkkaDotnetTutorial.Core.Messages;

// ──────────────────────────────────────────────
// Device Registration
// ──────────────────────────────────────────────

public sealed record RequestRegisterDevice(string GroupId, string DeviceId, DeviceType DeviceType);

public sealed record DeviceRegistered(string GroupId, string DeviceId);

public sealed record RequestDeviceList(long RequestId);

public sealed record ReplyDeviceList(long RequestId, IReadOnlySet<string> DeviceIds);

// ──────────────────────────────────────────────
// Telemetry (temperature, humidity, etc.)
// ──────────────────────────────────────────────

public sealed record RecordTelemetry(long RequestId, TelemetryReading Reading);

public sealed record TelemetryRecorded(long RequestId);

public sealed record RequestLatestTelemetry(long RequestId);

public sealed record ReplyLatestTelemetry(long RequestId, TelemetryReading? Reading);

// ──────────────────────────────────────────────
// Commands (sent TO devices)
// ──────────────────────────────────────────────

public sealed record SendCommand(long RequestId, DeviceCommand Command);

public sealed record CommandAcknowledged(long RequestId);

// ──────────────────────────────────────────────
// Alerts
// ──────────────────────────────────────────────

public sealed record DeviceAlert(string DeviceId, string GroupId, AlertSeverity Severity, string Message, DateTime Timestamp);

// ──────────────────────────────────────────────
// Group-level queries
// ──────────────────────────────────────────────

public sealed record RequestAllTelemetry(long RequestId);

public sealed record ReplyAllTelemetry(
    long RequestId,
    IReadOnlyDictionary<string, TelemetryReading?> Readings);

// ──────────────────────────────────────────────
// Lifecycle
// ──────────────────────────────────────────────

public sealed record RequestShutdownDevice(string DeviceId);

public sealed record DeviceShutdownAck(string DeviceId);

// ──────────────────────────────────────────────
// Supporting Types
// ──────────────────────────────────────────────

public enum DeviceType
{
    TemperatureSensor,
    HumiditySensor,
    MotionDetector,
    SmartSwitch,
    Gateway,
    Camera,
    Generic
}

public enum AlertSeverity
{
    Info,
    Warning,
    Critical
}

public sealed record TelemetryReading(
    string MetricName,
    double Value,
    string Unit,
    DateTime Timestamp)
{
    public static TelemetryReading Temperature(double celsius) =>
        new("temperature", celsius, "°C", DateTime.UtcNow);

    public static TelemetryReading Humidity(double percent) =>
        new("humidity", percent, "%", DateTime.UtcNow);

    public static TelemetryReading Motion(bool detected) =>
        new("motion", detected ? 1.0 : 0.0, "bool", DateTime.UtcNow);
}

public sealed record DeviceCommand(
    string Name,
    Dictionary<string, string>? Parameters = null)
{
    public static DeviceCommand TurnOn() => new("turn_on");
    public static DeviceCommand TurnOff() => new("turn_off");
    public static DeviceCommand SetThreshold(double value) =>
        new("set_threshold", new Dictionary<string, string> { ["value"] = value.ToString() });
}
