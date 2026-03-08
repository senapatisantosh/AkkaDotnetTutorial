using Akka.Actor;
using Akka.Event;
using AkkaDotnetTutorial.Core.Messages;

namespace AkkaDotnetTutorial.Core.Actors;

/// <summary>
/// Top-level actor — the root of the device actor hierarchy.
/// Creates and manages <see cref="DeviceGroupActor"/> children.
///
/// Supervision: escalates critical failures, restarts groups on transient errors.
/// </summary>
public sealed class DeviceManagerActor : ReceiveActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private readonly Dictionary<string, IActorRef> _groupActors = new();

    public DeviceManagerActor()
    {
        Receive<RequestRegisterDevice>(HandleRegisterDevice);
        Receive<DeviceAlert>(HandleAlert);
        Receive<Terminated>(HandleTerminated);
    }

    protected override void PreStart()
    {
        _log.Info("DeviceManager started");
    }

    protected override void PostStop()
    {
        _log.Info("DeviceManager stopped");
    }

    // ── Handlers ──────────────────────────────────────

    private void HandleRegisterDevice(RequestRegisterDevice msg)
    {
        if (!_groupActors.TryGetValue(msg.GroupId, out var groupActor))
        {
            groupActor = Context.ActorOf(
                DeviceGroupActor.Props(msg.GroupId),
                $"group-{msg.GroupId}");

            Context.Watch(groupActor);
            _groupActors[msg.GroupId] = groupActor;

            _log.Info("Created group [{0}]. Total groups: {1}", msg.GroupId, _groupActors.Count);
        }

        // Forward registration to the group
        groupActor.Forward(msg);
    }

    private void HandleAlert(DeviceAlert alert)
    {
        _log.Warning("[GLOBAL ALERT] [{0}] Group={1} Device={2}: {3}",
            alert.Severity, alert.GroupId, alert.DeviceId, alert.Message);
        // In production: forward to PubSub, Kafka, external alerting
    }

    private void HandleTerminated(Terminated t)
    {
        var groupId = _groupActors.FirstOrDefault(kv => kv.Value.Equals(t.ActorRef)).Key;
        if (groupId != null)
        {
            _groupActors.Remove(groupId);
            _log.Warning("Group [{0}] terminated unexpectedly. Remaining groups: {1}",
                groupId, _groupActors.Count);
        }
    }

    // ── Props Factory ─────────────────────────────────

    public static Props Props() =>
        Akka.Actor.Props.Create<DeviceManagerActor>();
}
