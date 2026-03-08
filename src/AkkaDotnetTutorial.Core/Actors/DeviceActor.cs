using Akka.Actor;
using Akka.Event;
using AkkaDotnetTutorial.Core.Messages;

namespace AkkaDotnetTutorial.Core.Actors;

/// <summary>
/// Leaf actor — one per physical/logical IoT device.
/// Owns telemetry state, processes commands, raises alerts.
///
/// Mailbox: default (FIFO, one message at a time).
/// Lifecycle: created by <see cref="DeviceGroupActor"/>, stopped on timeout or explicit shutdown.
/// </summary>
public sealed class DeviceActor : ReceiveActor
{
    private readonly string _groupId;
    private readonly string _deviceId;
    private readonly DeviceType _deviceType;
    private readonly ILoggingAdapter _log = Context.GetLogger();

    private TelemetryReading? _lastReading;
    private DateTime _lastSeen = DateTime.UtcNow;

    public DeviceActor(string groupId, string deviceId, DeviceType deviceType)
    {
        _groupId = groupId;
        _deviceId = deviceId;
        _deviceType = deviceType;

        // --- Telemetry ---
        Receive<RecordTelemetry>(HandleRecordTelemetry);
        Receive<RequestLatestTelemetry>(HandleRequestLatestTelemetry);

        // --- Commands ---
        Receive<SendCommand>(HandleSendCommand);

        // --- Lifecycle ---
        Receive<RequestShutdownDevice>(HandleShutdown);
        Receive<ReceiveTimeout>(_ => HandleInactivityTimeout());
    }

    protected override void PreStart()
    {
        _log.Info("Device [{0}] in group [{1}] started (type={2})", _deviceId, _groupId, _deviceType);
        // Auto-shutdown after 5 minutes of inactivity (configurable in production)
        Context.SetReceiveTimeout(TimeSpan.FromMinutes(5));
    }

    protected override void PostStop()
    {
        _log.Info("Device [{0}] in group [{1}] stopped", _deviceId, _groupId);
    }

    // ── Handlers ──────────────────────────────────────

    private void HandleRecordTelemetry(RecordTelemetry msg)
    {
        _lastReading = msg.Reading;
        _lastSeen = DateTime.UtcNow;
        _log.Debug("Device [{0}] recorded {1}={2}{3}",
            _deviceId, msg.Reading.MetricName, msg.Reading.Value, msg.Reading.Unit);

        // Check alert thresholds
        EvaluateAlertRules(msg.Reading);

        Sender.Tell(new TelemetryRecorded(msg.RequestId));
    }

    private void HandleRequestLatestTelemetry(RequestLatestTelemetry msg)
    {
        Sender.Tell(new ReplyLatestTelemetry(msg.RequestId, _lastReading));
    }

    private void HandleSendCommand(SendCommand msg)
    {
        _log.Info("Device [{0}] executing command: {1}", _deviceId, msg.Command.Name);
        _lastSeen = DateTime.UtcNow;
        Sender.Tell(new CommandAcknowledged(msg.RequestId));
    }

    private void HandleShutdown(RequestShutdownDevice msg)
    {
        _log.Info("Device [{0}] shutting down by request", _deviceId);
        Sender.Tell(new DeviceShutdownAck(_deviceId));
        Context.Stop(Self);
    }

    private void HandleInactivityTimeout()
    {
        _log.Warning("Device [{0}] timed out after inactivity — stopping", _deviceId);
        Context.Stop(Self);
    }

    // ── Alert Rules ──────────────────────────────────

    private void EvaluateAlertRules(TelemetryReading reading)
    {
        if (reading.MetricName == "temperature" && reading.Value > 80.0)
        {
            var alert = new DeviceAlert(
                _deviceId, _groupId,
                AlertSeverity.Critical,
                $"Temperature {reading.Value}{reading.Unit} exceeds threshold",
                DateTime.UtcNow);
            Context.Parent.Tell(alert);
        }

        if (reading.MetricName == "humidity" && reading.Value > 95.0)
        {
            var alert = new DeviceAlert(
                _deviceId, _groupId,
                AlertSeverity.Warning,
                $"Humidity {reading.Value}{reading.Unit} exceeds threshold",
                DateTime.UtcNow);
            Context.Parent.Tell(alert);
        }
    }

    // ── Props Factory ─────────────────────────────────

    public static Props Props(string groupId, string deviceId, DeviceType deviceType) =>
        Akka.Actor.Props.Create(() => new DeviceActor(groupId, deviceId, deviceType));
}
