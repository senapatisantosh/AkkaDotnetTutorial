using Akka.Actor;
using Akka.Event;
using AkkaDotnetTutorial.Core.Messages;

namespace AkkaDotnetTutorial.Core.Actors;

/// <summary>
/// Short-lived actor that fans out telemetry requests to all devices in a group
/// and collects responses within a timeout.
///
/// Pattern: Scatter-Gather with timeout.
/// This actor self-terminates once all replies arrive or the timeout expires.
/// </summary>
public sealed class DeviceGroupQueryActor : ReceiveActor
{
    private readonly long _requestId;
    private readonly IActorRef _requester;
    private readonly ILoggingAdapter _log = Context.GetLogger();

    private readonly Dictionary<string, TelemetryReading?> _readings = new();
    private readonly HashSet<string> _pendingDevices;

    public DeviceGroupQueryActor(
        Dictionary<string, IActorRef> deviceActors,
        long requestId,
        IActorRef requester,
        TimeSpan timeout)
    {
        _requestId = requestId;
        _requester = requester;
        _pendingDevices = deviceActors.Keys.ToHashSet();

        // Ask each device
        foreach (var (deviceId, actorRef) in deviceActors)
        {
            actorRef.Tell(new RequestLatestTelemetry(requestId));
            Context.Watch(actorRef);
        }

        // Handle responses
        Receive<ReplyLatestTelemetry>(HandleReply);
        Receive<Terminated>(HandleTerminated);
        Receive<QueryTimeout>(_ => HandleTimeout());

        // Schedule timeout
        Context.System.Scheduler.ScheduleTellOnce(
            timeout, Self, new QueryTimeout(), ActorRefs.NoSender);
    }

    private void HandleReply(ReplyLatestTelemetry reply)
    {
        var deviceId = _pendingDevices
            .FirstOrDefault(d => Context.Sender.Path.Name == $"device-{d}");

        if (deviceId != null)
        {
            _readings[deviceId] = reply.Reading;
            _pendingDevices.Remove(deviceId);
            CheckComplete();
        }
    }

    private void HandleTerminated(Terminated t)
    {
        var deviceId = _pendingDevices
            .FirstOrDefault(d => t.ActorRef.Path.Name == $"device-{d}");

        if (deviceId != null)
        {
            _readings[deviceId] = null; // Device died — no reading
            _pendingDevices.Remove(deviceId);
            CheckComplete();
        }
    }

    private void HandleTimeout()
    {
        // Fill remaining as null
        foreach (var deviceId in _pendingDevices)
        {
            _readings[deviceId] = null;
        }
        _pendingDevices.Clear();

        _log.Warning("Query [{0}] timed out with {1} missing replies", _requestId, _readings.Count(kv => kv.Value == null));
        RespondAndStop();
    }

    private void CheckComplete()
    {
        if (_pendingDevices.Count == 0)
        {
            RespondAndStop();
        }
    }

    private void RespondAndStop()
    {
        _requester.Tell(new ReplyAllTelemetry(_requestId, _readings));
        Context.Stop(Self);
    }

    private sealed record QueryTimeout;

    public static Props Props(
        Dictionary<string, IActorRef> deviceActors,
        long requestId,
        IActorRef requester,
        TimeSpan timeout) =>
        Akka.Actor.Props.Create(() =>
            new DeviceGroupQueryActor(deviceActors, requestId, requester, timeout));
}
