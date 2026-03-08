using Akka.Actor;
using Akka.Event;
using AkkaDotnetTutorial.Core.Messages;

namespace AkkaDotnetTutorial.Core.Actors;

/// <summary>
/// Mid-tier actor — one per logical group of devices (e.g. "building-a", "floor-3").
/// Manages child <see cref="DeviceActor"/> instances and handles group-level queries.
///
/// Supervision: restarts child DeviceActors on failure (default strategy).
/// </summary>
public sealed class DeviceGroupActor : ReceiveActor
{
    private readonly string _groupId;
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private readonly Dictionary<string, IActorRef> _deviceActors = new();

    public DeviceGroupActor(string groupId)
    {
        _groupId = groupId;

        Receive<RequestRegisterDevice>(HandleRegisterDevice);
        Receive<RequestDeviceList>(HandleDeviceList);
        Receive<RequestAllTelemetry>(HandleAllTelemetry);
        Receive<DeviceAlert>(HandleAlert);
        Receive<Terminated>(HandleTerminated);
    }

    protected override void PreStart()
    {
        _log.Info("DeviceGroup [{0}] started", _groupId);
    }

    protected override void PostStop()
    {
        _log.Info("DeviceGroup [{0}] stopped", _groupId);
    }

    // ── Handlers ──────────────────────────────────────

    private void HandleRegisterDevice(RequestRegisterDevice msg)
    {
        if (msg.GroupId != _groupId)
        {
            _log.Warning("Ignoring registration for group [{0}] — this is group [{1}]", msg.GroupId, _groupId);
            return;
        }

        if (_deviceActors.ContainsKey(msg.DeviceId))
        {
            _log.Debug("Device [{0}] already registered in group [{1}]", msg.DeviceId, _groupId);
        }
        else
        {
            var deviceActor = Context.ActorOf(
                DeviceActor.Props(_groupId, msg.DeviceId, msg.DeviceType),
                $"device-{msg.DeviceId}");

            Context.Watch(deviceActor);
            _deviceActors[msg.DeviceId] = deviceActor;

            _log.Info("Registered device [{0}] in group [{1}] (type={2}). Total devices: {3}",
                msg.DeviceId, _groupId, msg.DeviceType, _deviceActors.Count);
        }

        Sender.Tell(new DeviceRegistered(msg.GroupId, msg.DeviceId));
    }

    private void HandleDeviceList(RequestDeviceList msg)
    {
        Sender.Tell(new ReplyDeviceList(msg.RequestId, _deviceActors.Keys.ToHashSet()));
    }

    private void HandleAllTelemetry(RequestAllTelemetry msg)
    {
        // Fan-out query: ask each device for its latest telemetry
        var actorRefs = _deviceActors.ToDictionary(kv => kv.Key, kv => kv.Value);
        var queryActor = Context.ActorOf(
            DeviceGroupQueryActor.Props(actorRefs, msg.RequestId, Sender, TimeSpan.FromSeconds(5)));
    }

    private void HandleAlert(DeviceAlert alert)
    {
        _log.Warning("[ALERT] [{0}] Device={1}: {2}", alert.Severity, alert.DeviceId, alert.Message);
        // Forward alerts up to the manager
        Context.Parent.Tell(alert);
    }

    private void HandleTerminated(Terminated t)
    {
        var deviceId = _deviceActors.FirstOrDefault(kv => kv.Value.Equals(t.ActorRef)).Key;
        if (deviceId != null)
        {
            _deviceActors.Remove(deviceId);
            _log.Info("Device [{0}] removed from group [{1}] (terminated). Remaining: {2}",
                deviceId, _groupId, _deviceActors.Count);
        }
    }

    // ── Helpers ───────────────────────────────────────

    public IActorRef? GetDeviceActor(string deviceId) =>
        _deviceActors.GetValueOrDefault(deviceId);

    // ── Props Factory ─────────────────────────────────

    public static Props Props(string groupId) =>
        Akka.Actor.Props.Create(() => new DeviceGroupActor(groupId));
}
