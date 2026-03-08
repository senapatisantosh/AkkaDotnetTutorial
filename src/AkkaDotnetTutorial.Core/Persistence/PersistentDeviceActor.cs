using Akka.Actor;
using Akka.Event;
using Akka.Persistence;
using AkkaDotnetTutorial.Core.Messages;

namespace AkkaDotnetTutorial.Core.Persistence;

/// <summary>
/// Event-sourced version of DeviceActor using Akka.Persistence.
///
/// How Event Sourcing works here:
///   1. Command arrives (e.g. RecordTelemetry)
///   2. Actor validates and creates an Event (e.g. TelemetryRecordedEvent)
///   3. Event is persisted to the Journal (SQL database)
///   4. After persistence confirms, actor updates its in-memory state
///   5. On recovery (crash/restart), events are replayed to rebuild state
///
/// Snapshots: taken every N events to speed up recovery.
/// Journal: backed by Akka.Persistence.Sql (SQL Server, PostgreSQL, SQLite, etc.)
/// </summary>
public sealed class PersistentDeviceActor : ReceivePersistentActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private const int SnapshotInterval = 50;

    // Persistence ID must be globally unique — used as the journal key
    public override string PersistenceId { get; }

    // ── In-memory state (rebuilt from events on recovery) ──
    private DeviceState _state;

    public PersistentDeviceActor(string groupId, string deviceId, DeviceType deviceType)
    {
        PersistenceId = $"device-{groupId}-{deviceId}";
        _state = new DeviceState(deviceId, groupId, deviceType);

        // ── Commands (normal operation) ──
        Command<RecordTelemetry>(HandleRecordTelemetry);
        Command<SendCommand>(HandleSendCommand);
        Command<RequestLatestTelemetry>(HandleRequestTelemetry);
        Command<RequestShutdownDevice>(HandleShutdown);

        // ── Recovery (replaying events from journal) ──
        Recover<TelemetryRecordedEvent>(ApplyEvent);
        Recover<CommandSentEvent>(ApplyEvent);
        Recover<DeviceStateSnapshot>(ApplySnapshot);
        Recover<SnapshotOffer>(offer =>
        {
            if (offer.Snapshot is DeviceStateSnapshot snapshot)
                ApplySnapshot(snapshot);
        });
    }

    // ── Command Handlers ──────────────────────────────

    private void HandleRecordTelemetry(RecordTelemetry cmd)
    {
        var evt = new TelemetryRecordedEvent(
            _state.DeviceId,
            cmd.Reading);

        // Persist first, then update state
        Persist(evt, e =>
        {
            ApplyEvent(e);
            _log.Debug("Persisted telemetry for [{0}]: {1}={2}{3}",
                _state.DeviceId, e.Reading.MetricName, e.Reading.Value, e.Reading.Unit);

            Sender.Tell(new TelemetryRecorded(cmd.RequestId));
            MaybeSnapshot();
        });
    }

    private void HandleSendCommand(SendCommand cmd)
    {
        var evt = new CommandSentEvent(
            _state.DeviceId,
            cmd.Command,
            DateTime.UtcNow);

        Persist(evt, e =>
        {
            ApplyEvent(e);
            Sender.Tell(new CommandAcknowledged(cmd.RequestId));
            MaybeSnapshot();
        });
    }

    private void HandleRequestTelemetry(RequestLatestTelemetry cmd)
    {
        Sender.Tell(new ReplyLatestTelemetry(cmd.RequestId, _state.LastReading));
    }

    private void HandleShutdown(RequestShutdownDevice cmd)
    {
        // Take a final snapshot before shutdown
        SaveSnapshot(_state.ToSnapshot());
        Sender.Tell(new DeviceShutdownAck(_state.DeviceId));
        Context.Stop(Self);
    }

    // ── Event Application (state transitions) ─────────

    private void ApplyEvent(TelemetryRecordedEvent evt)
    {
        _state = _state with
        {
            LastReading = evt.Reading,
            EventCount = _state.EventCount + 1,
            LastSeen = DateTime.UtcNow
        };
    }

    private void ApplyEvent(CommandSentEvent evt)
    {
        _state = _state with
        {
            LastCommand = evt.Command,
            EventCount = _state.EventCount + 1,
            LastSeen = DateTime.UtcNow
        };
    }

    private void ApplySnapshot(DeviceStateSnapshot snapshot)
    {
        _state = _state with
        {
            LastReading = snapshot.LastReading,
            IsOnline = snapshot.IsOnline,
            LastSeen = snapshot.LastSeen
        };
        _log.Debug("Recovered device [{0}] from snapshot", _state.DeviceId);
    }

    // ── Snapshot Management ───────────────────────────

    private void MaybeSnapshot()
    {
        if (_state.EventCount % SnapshotInterval == 0)
        {
            _log.Debug("Taking snapshot for [{0}] at event #{1}", _state.DeviceId, _state.EventCount);
            SaveSnapshot(_state.ToSnapshot());
        }
    }

    // ── Props Factory ─────────────────────────────────

    public static Props Props(string groupId, string deviceId, DeviceType deviceType) =>
        Akka.Actor.Props.Create(() => new PersistentDeviceActor(groupId, deviceId, deviceType));
}

/// <summary>
/// Immutable state record rebuilt from events during recovery.
/// </summary>
public sealed record DeviceState(
    string DeviceId,
    string GroupId,
    DeviceType DeviceType)
{
    public TelemetryReading? LastReading { get; init; }
    public DeviceCommand? LastCommand { get; init; }
    public bool IsOnline { get; init; } = true;
    public DateTime LastSeen { get; init; } = DateTime.UtcNow;
    public long EventCount { get; init; }

    public DeviceStateSnapshot ToSnapshot() => new(
        DeviceId, GroupId, DeviceType, LastReading, IsOnline, LastSeen);
}
