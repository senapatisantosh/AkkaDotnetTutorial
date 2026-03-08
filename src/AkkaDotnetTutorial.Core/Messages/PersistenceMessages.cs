namespace AkkaDotnetTutorial.Core.Messages;

// ──────────────────────────────────────────────
// Events persisted via Akka.Persistence
// These are the "facts" stored in the journal.
// ──────────────────────────────────────────────

public sealed record DeviceRegisteredEvent(
    string GroupId,
    string DeviceId,
    DeviceType DeviceType,
    DateTime RegisteredAt);

public sealed record TelemetryRecordedEvent(
    string DeviceId,
    TelemetryReading Reading);

public sealed record CommandSentEvent(
    string DeviceId,
    DeviceCommand Command,
    DateTime SentAt);

public sealed record AlertRaisedEvent(
    string DeviceId,
    string GroupId,
    AlertSeverity Severity,
    string Message,
    DateTime RaisedAt);

public sealed record DeviceRemovedEvent(
    string DeviceId,
    DateTime RemovedAt);

// ──────────────────────────────────────────────
// Snapshot (state checkpoint)
// ──────────────────────────────────────────────

public sealed record DeviceStateSnapshot(
    string DeviceId,
    string GroupId,
    DeviceType DeviceType,
    TelemetryReading? LastReading,
    bool IsOnline,
    DateTime LastSeen);
