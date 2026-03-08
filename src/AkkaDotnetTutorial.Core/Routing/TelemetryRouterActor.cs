using Akka.Actor;
using Akka.Event;
using Akka.Routing;
using AkkaDotnetTutorial.Core.Messages;

namespace AkkaDotnetTutorial.Core.Routing;

/// <summary>
/// Demonstrates Akka.NET routing strategies for distributing telemetry processing
/// across a pool of worker actors.
///
/// Routing strategies shown:
///   - RoundRobin: evenly distributes work across workers
///   - ConsistentHash: routes by device ID (same device always hits same worker)
///   - Broadcast: sends to ALL workers (useful for cache invalidation, config updates)
///
/// In IoT context: use RoundRobin for general load balancing,
/// ConsistentHash when you need per-device state affinity,
/// Broadcast for system-wide commands.
/// </summary>
public sealed class TelemetryRouterActor : ReceiveActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private readonly IActorRef _roundRobinRouter;
    private readonly IActorRef _consistentHashRouter;
    private readonly IActorRef _broadcastRouter;

    public TelemetryRouterActor(int poolSize = 5)
    {
        // ── Round-Robin Pool ──
        // Work is distributed evenly across workers.
        // Best for: stateless telemetry processing, logging, metrics aggregation.
        _roundRobinRouter = Context.ActorOf(
            Akka.Actor.Props.Create<TelemetryWorkerActor>()
                .WithRouter(new RoundRobinPool(poolSize)),
            "round-robin-pool");

        // ── Consistent-Hash Pool ──
        // Same deviceId always routes to the same worker.
        // Best for: per-device aggregation, deduplication, rate limiting.
        _consistentHashRouter = Context.ActorOf(
            Akka.Actor.Props.Create<TelemetryWorkerActor>()
                .WithRouter(new ConsistentHashingPool(poolSize)),
            "consistent-hash-pool");

        // ── Broadcast Pool ──
        // Every message goes to ALL workers.
        // Best for: cache warming, config pushes, "stop all" commands.
        _broadcastRouter = Context.ActorOf(
            Akka.Actor.Props.Create<TelemetryWorkerActor>()
                .WithRouter(new BroadcastPool(poolSize)),
            "broadcast-pool");

        Receive<RouteRoundRobin>(msg =>
        {
            _log.Debug("Routing via RoundRobin: {0}", msg.Payload);
            _roundRobinRouter.Tell(msg.Payload);
        });

        Receive<RouteConsistentHash>(msg =>
        {
            _log.Debug("Routing via ConsistentHash key={0}", msg.HashKey);
            _consistentHashRouter.Tell(new ConsistentHashableEnvelope(msg.Payload, msg.HashKey));
        });

        Receive<RouteBroadcast>(msg =>
        {
            _log.Debug("Broadcasting to all workers");
            _broadcastRouter.Tell(msg.Payload);
        });
    }

    public static Props Props(int poolSize = 5) =>
        Akka.Actor.Props.Create(() => new TelemetryRouterActor(poolSize));
}

// ── Routing envelope messages ─────────────────────

public sealed record RouteRoundRobin(object Payload);
public sealed record RouteConsistentHash(string HashKey, object Payload);
public sealed record RouteBroadcast(object Payload);

/// <summary>
/// Stateless worker that processes telemetry.
/// In production, this might write to a time-series DB, compute rolling averages, etc.
/// </summary>
public sealed class TelemetryWorkerActor : ReceiveActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private int _processedCount;

    public TelemetryWorkerActor()
    {
        Receive<RecordTelemetry>(msg =>
        {
            _processedCount++;
            _log.Debug("Worker [{0}] processed telemetry #{1}: {2}={3}{4}",
                Self.Path.Name, _processedCount,
                msg.Reading.MetricName, msg.Reading.Value, msg.Reading.Unit);
            Sender.Tell(new TelemetryRecorded(msg.RequestId));
        });

        ReceiveAny(msg =>
        {
            _processedCount++;
            _log.Debug("Worker [{0}] processed message #{1}: {2}",
                Self.Path.Name, _processedCount, msg.GetType().Name);
        });
    }
}
