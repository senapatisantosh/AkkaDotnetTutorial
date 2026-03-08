# Akka Streams — Telemetry Processing Pipeline

## Overview

Akka Streams provides backpressure-aware data processing pipelines. Unlike raw actors, streams automatically slow down producers when consumers can't keep up — critical when 1000 IoT devices flood telemetry simultaneously.

## Actors vs Streams: When to Use Which

| Use Case | Actors | Streams |
|----------|--------|---------|
| Stateful entities (devices) | Best | Awkward |
| Data transformation pipelines | Verbose | Best |
| Backpressure handling | Manual | Automatic |
| Fan-out / fan-in | Manual wiring | Built-in operators |
| Long-lived behavior | Best | Not designed for |
| ETL / data processing | Possible | Best |

## Filter Pipeline

Source → Filter → Transform → Throttle → Sink

```mermaid
flowchart LR
    Source["Source<br/>(device readings)"]
    Filter["Where<br/>(value ≠ 0)"]
    Transform["Select<br/>(enrich metadata)"]
    Throttle["Throttle<br/>(100/sec max)"]
    Sink["Sink<br/>(log output)"]

    Source --> Filter --> Transform --> Throttle --> Sink

    style Source fill:#4CAF50,color:white
    style Sink fill:#2196F3,color:white
```

```mermaid
sequenceDiagram
    participant Source as Source (1000 readings)
    participant Filter as Where (value ≠ 0)
    participant Transform as Select (enrich)
    participant Throttle as Throttle (100/sec)
    participant Sink as ForEach (log)

    Source->>Filter: TelemetryReading(temp=22.5)
    Filter->>Transform: passes (value ≠ 0)
    Transform->>Throttle: ProcessedTelemetry(temp=22.5, processedAt=...)
    Throttle->>Sink: 100/sec max rate
    Sink->>Sink: Log output

    Source->>Filter: TelemetryReading(temp=0.0)
    Filter--xFilter: dropped (value = 0)

    Note over Throttle: If Sink is slow,<br/>Throttle signals backpressure<br/>upstream to Source
```

## Aggregation Pipeline (Windowed Averages)

```mermaid
flowchart LR
    Source["Source"]
    GroupBy["GroupBy<br/>(metric name)"]

    subgraph Temp["temperature substream"]
        Grouped1["Grouped(10)"] --> Avg1["Average"]
    end

    subgraph Humid["humidity substream"]
        Grouped2["Grouped(10)"] --> Avg2["Average"]
    end

    Merge["MergeSubstreams"]
    Sink["Sink.ActorRef<br/>(output actor)"]

    Source --> GroupBy
    GroupBy --> Temp
    GroupBy --> Humid
    Temp --> Merge
    Humid --> Merge
    Merge --> Sink
```

```mermaid
sequenceDiagram
    participant Source
    participant GroupBy
    participant TempWindow as Temperature Window (10)
    participant HumidWindow as Humidity Window (10)
    participant Actor as Output Actor

    Source->>GroupBy: temp=22.5
    GroupBy->>TempWindow: buffer (1/10)
    Source->>GroupBy: humid=65.0
    GroupBy->>HumidWindow: buffer (1/10)
    Source->>GroupBy: temp=23.0
    GroupBy->>TempWindow: buffer (2/10)

    Note over TempWindow: ... accumulate 10 readings ...

    TempWindow->>Actor: AggregatedTelemetry(avg=22.8, min=21.5, max=24.0, count=10)
    HumidWindow->>Actor: AggregatedTelemetry(avg=66.2, min=60.0, max=72.0, count=10)
```

## Fan-Out Pipeline

```mermaid
flowchart TB
    Source["Source<br/>(all telemetry)"]
    Router["Select<br/>(route by metric)"]

    Source --> Router
    Router -->|"temperature"| TH[Temperature Handler Actor]
    Router -->|"humidity"| HH[Humidity Handler Actor]
    Router -->|"other"| DH[Default Handler Actor]
```

## Backpressure Explained

```mermaid
sequenceDiagram
    participant Producer as 1000 IoT Devices
    participant Buffer as Stream Buffer
    participant Processing as Processing Stage
    participant DB as Database Sink

    Producer->>Buffer: 500 readings/sec
    Buffer->>Processing: Process at capacity
    Processing->>DB: Write 100/sec (slow)

    Note over DB: Database is slow!

    DB-->>Processing: Backpressure signal
    Processing-->>Buffer: Slow down
    Buffer-->>Producer: Demand reduced

    Note over Producer: Automatically throttled<br/>to match DB capacity
    Note over Buffer: No OOM, no data loss
```

## Actor-Based Source

Devices can push telemetry into a stream via an actor reference:

```csharp
var source = TelemetryStreamPipeline.CreateActorSource(system);
// source materializes to an IActorRef
// Any actor can send TelemetryReading messages to this ref
// They flow through the stream pipeline with backpressure
```

## Source Files

| File | Purpose |
|------|---------|
| `src/.../Streams/TelemetryStreamPipeline.cs` | All three pipeline configurations |
| `src/.../Streams/TelemetryStreamPipeline.cs` → `ProcessedTelemetry` | Enriched reading type |
| `src/.../Streams/TelemetryStreamPipeline.cs` → `AggregatedTelemetry` | Windowed average type |
