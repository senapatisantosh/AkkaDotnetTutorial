using Akka;
using Akka.Actor;
using Akka.Event;
using Akka.Streams;
using Akka.Streams.Dsl;
using AkkaDotnetTutorial.Core.Messages;

namespace AkkaDotnetTutorial.Core.Streams;

/// <summary>
/// Akka Streams pipeline for processing IoT telemetry data.
///
/// Streams vs Actors for data processing:
///   - Actors: best for stateful, long-lived entities with complex behavior
///   - Streams: best for data transformation pipelines with backpressure
///
/// This pipeline demonstrates:
///   1. Source: incoming telemetry from devices
///   2. Flow: filtering, transformation, windowed aggregation
///   3. Sink: output to console, actors, or external systems
///
/// Backpressure: if the sink can't keep up, the source automatically slows down.
/// This prevents OOM when 1000 devices flood telemetry simultaneously.
/// </summary>
public static class TelemetryStreamPipeline
{
    /// <summary>
    /// Creates a stream that filters and processes telemetry readings.
    /// Source → Filter → Transform → Throttle → Sink
    /// </summary>
    public static IRunnableGraph<NotUsed> CreateFilterPipeline(
        Source<TelemetryReading, NotUsed> source,
        ActorSystem system)
    {
        var log = Logging.GetLogger(system, nameof(TelemetryStreamPipeline));

        return source
            // Stage 1: Filter out noise (e.g. unchanged readings)
            .Where(r => r.Value != 0.0)

            // Stage 2: Transform — enrich with processing metadata
            .Select(r => new ProcessedTelemetry(
                r.MetricName,
                r.Value,
                r.Unit,
                r.Timestamp,
                ProcessedAt: DateTime.UtcNow))

            // Stage 3: Throttle — max 100 readings per second to prevent flooding
            .Throttle(100, TimeSpan.FromSeconds(1), 10, ThrottleMode.Shaping)

            // Stage 4: Sink — log processed readings
            .To(Sink.ForEach<ProcessedTelemetry>(pt =>
                log.Info("[STREAM] Processed: {0}={1}{2} (latency={3}ms)",
                    pt.MetricName, pt.Value, pt.Unit,
                    (pt.ProcessedAt - pt.Timestamp).TotalMilliseconds)))
            .Named("telemetry-filter-pipeline");
    }

    /// <summary>
    /// Creates a stream that groups telemetry by metric and computes
    /// windowed averages over a sliding time window.
    /// </summary>
    public static IRunnableGraph<NotUsed> CreateAggregationPipeline(
        Source<TelemetryReading, NotUsed> source,
        IActorRef outputActor,
        ActorSystem system)
    {
        return source
            // Group by metric name (temperature, humidity, etc.)
            .GroupBy(10, r => r.MetricName)

            // Buffer readings in windows of 10
            .Grouped(10)

            // Compute average per window
            .Select(window =>
            {
                var readings = window.ToList();
                var avg = readings.Average(r => r.Value);
                var metric = readings.First().MetricName;
                var unit = readings.First().Unit;

                return new AggregatedTelemetry(
                    metric,
                    avg,
                    readings.Min(r => r.Value),
                    readings.Max(r => r.Value),
                    readings.Count,
                    unit,
                    DateTime.UtcNow);
            })

            .MergeSubstreams()

            // Send aggregated results to an actor
            .To(Sink.ActorRef<AggregatedTelemetry>(
                outputActor,
                new StreamCompleted(),
                ex => new StreamFailed(ex.Message)))
            .Named("telemetry-aggregation-pipeline");
    }

    /// <summary>
    /// Creates a fan-out pipeline that routes telemetry to different sinks
    /// based on the metric type.
    /// </summary>
    public static IRunnableGraph<NotUsed> CreateFanOutPipeline(
        Source<TelemetryReading, NotUsed> source,
        IActorRef temperatureHandler,
        IActorRef humidityHandler,
        IActorRef defaultHandler,
        ActorSystem system)
    {
        return source
            .Select(r =>
            {
                // Route to the appropriate handler based on metric type
                IActorRef target = r.MetricName switch
                {
                    "temperature" => temperatureHandler,
                    "humidity" => humidityHandler,
                    _ => defaultHandler
                };
                target.Tell(r);
                return r;
            })
            .To(Sink.Ignore<TelemetryReading>())
            .Named("telemetry-fanout-pipeline");
    }

    /// <summary>
    /// Demonstrates a Source that can be fed by an actor (ActorRef source).
    /// Devices push telemetry into the stream via an actor reference.
    /// </summary>
    public static Source<TelemetryReading, IActorRef> CreateActorSource(ActorSystem system)
    {
        return Source.ActorRef<TelemetryReading>(
            bufferSize: 1000,
            overflowStrategy: OverflowStrategy.DropHead);
    }
}

// ── Stream data types ─────────────────────────────

public sealed record ProcessedTelemetry(
    string MetricName,
    double Value,
    string Unit,
    DateTime Timestamp,
    DateTime ProcessedAt);

public sealed record AggregatedTelemetry(
    string MetricName,
    double Average,
    double Min,
    double Max,
    int SampleCount,
    string Unit,
    DateTime WindowEnd);

public sealed record StreamCompleted;
public sealed record StreamFailed(string Reason);
