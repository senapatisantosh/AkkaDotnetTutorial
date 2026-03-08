using Akka.Actor;
using Akka.Cluster.Sharding;
using Akka.Event;
using AkkaDotnetTutorial.Core.Messages;

namespace AkkaDotnetTutorial.Core.Coordination;

/// <summary>
/// Demonstrates coordination patterns for scaling IoT device management:
///
/// 1. Cluster Singleton — a single instance across the cluster for:
///    - Global alert aggregation
///    - Device fleet health monitoring
///    - Lease/lock management
///
/// 2. Cluster Sharding — distributes device actors across cluster nodes:
///    - Each device gets a unique entity ID
///    - Akka automatically routes messages to the correct node
///    - Devices can passivate (sleep) and reactivate on demand
///
/// This file shows the sharding message extractor and entity setup.
/// </summary>
public sealed class DeviceCoordinatorActor : ReceiveActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();

    public DeviceCoordinatorActor()
    {
        Receive<StartCoordination>(_ => HandleStart());
    }

    private void HandleStart()
    {
        _log.Info("DeviceCoordinator starting — setting up sharding");

        // Note: In a real cluster, you'd call ClusterSharding.Get(Context.System).Start(...)
        // Here we demonstrate the configuration pattern.
        _log.Info("Sharding config:");
        _log.Info("  TypeName      = 'iot-device'");
        _log.Info("  EntityProps   = DeviceActor.Props(groupId, deviceId, deviceType)");
        _log.Info("  MessageExtractor = DeviceMessageExtractor");
        _log.Info("  Max shards    = 100 (tune based on cluster size)");

        Sender.Tell(new CoordinationStarted());
    }

    public static Props Props() =>
        Akka.Actor.Props.Create<DeviceCoordinatorActor>();
}

public sealed record StartCoordination;
public sealed record CoordinationStarted;

/// <summary>
/// Extracts entity ID and shard ID from device messages for Cluster Sharding.
///
/// Sharding strategy: hash deviceId into N shards.
/// This ensures even distribution and locality — all messages for one device
/// land on the same shard (and therefore the same node).
/// </summary>
public sealed class DeviceMessageExtractor : HashCodeMessageExtractor
{
    // 100 shards — good for clusters of 3-20 nodes with 10-1000 devices
    public DeviceMessageExtractor() : base(maxNumberOfShards: 100)
    {
    }

    public override string EntityId(object message) => message switch
    {
        RequestRegisterDevice msg => msg.DeviceId,
        RecordTelemetry msg => msg.RequestId.ToString(),
        SendCommand msg => msg.RequestId.ToString(),
        ShardRegion.StartEntity start => start.EntityId,
        _ => string.Empty
    };

    public override object EntityMessage(object message) => message switch
    {
        // Unwrap if wrapped in ShardingEnvelope
        ShardingEnvelope envelope => envelope.Message,
        _ => message
    };
}

/// <summary>
/// Wraps a message with a target entity ID for cluster sharding.
/// </summary>
public sealed record ShardingEnvelope(string EntityId, object Message);

/// <summary>
/// Shows how to configure a Cluster Singleton for fleet-wide coordination.
///
/// Use case: a single FleetMonitorActor that aggregates health metrics
/// from all device groups and makes cluster-wide decisions.
///
/// If the node hosting the singleton goes down, it automatically
/// migrates to another node.
/// </summary>
public sealed class FleetMonitorActor : ReceiveActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private int _totalAlerts;
    private readonly Dictionary<string, int> _alertsByGroup = new();

    public FleetMonitorActor()
    {
        Receive<DeviceAlert>(HandleAlert);
        Receive<RequestFleetStatus>(_ => HandleFleetStatus());
    }

    private void HandleAlert(DeviceAlert alert)
    {
        _totalAlerts++;
        _alertsByGroup[alert.GroupId] = _alertsByGroup.GetValueOrDefault(alert.GroupId) + 1;
        _log.Warning("Fleet alert #{0}: [{1}] {2} from device {3} in group {4}",
            _totalAlerts, alert.Severity, alert.Message, alert.DeviceId, alert.GroupId);
    }

    private void HandleFleetStatus()
    {
        Sender.Tell(new FleetStatus(_totalAlerts, _alertsByGroup));
    }

    public static Props Props() =>
        Akka.Actor.Props.Create<FleetMonitorActor>();
}

public sealed record RequestFleetStatus;
public sealed record FleetStatus(int TotalAlerts, Dictionary<string, int> AlertsByGroup);
