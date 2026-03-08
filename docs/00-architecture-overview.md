# Architecture Overview — Akka.NET IoT Tutorial

## System Architecture

```mermaid
flowchart TB
    subgraph Host["Console Host (Program.cs)"]
        AS["ActorSystem 'iot-tutorial'"]
    end

    subgraph ActorHierarchy["Actor Hierarchy"]
        DM[DeviceManagerActor]
        DG1[DeviceGroupActor<br/>"building-a"]
        DG2[DeviceGroupActor<br/>"building-b"]
        DG3[DeviceGroupActor<br/>"warehouse"]
        DA1[DeviceActor x5]
        DA2[DeviceActor x3]
        DA3[DeviceActor x3]
    end

    subgraph Routing["Routing Layer"]
        RR[RoundRobinPool]
        CH[ConsistentHashPool]
        BC[BroadcastPool]
        Workers["TelemetryWorker x5"]
    end

    subgraph Persistence["Persistence Layer"]
        PDA[PersistentDeviceActor]
        Journal[(SQL Journal)]
        Snapshots[(Snapshot Store)]
    end

    subgraph PubSub["Pub/Sub Layer"]
        KP[KafkaPubSubActor]
        RP[RedisPubSubActor]
        Kafka[(Apache Kafka)]
        Redis[(Redis)]
    end

    subgraph Streams["Streams Layer"]
        Filter[Filter Pipeline]
        Agg[Aggregation Pipeline]
        FanOut[Fan-Out Pipeline]
    end

    subgraph Coordination["Coordination Layer"]
        Coord[DeviceCoordinatorActor]
        Fleet[FleetMonitorActor<br/>"singleton"]
        Sharding["Cluster Sharding"]
    end

    AS --> DM
    DM --> DG1 & DG2 & DG3
    DG1 --> DA1
    DG2 --> DA2
    DG3 --> DA3

    DA1 --> KP & RP
    KP --> Kafka
    RP --> Redis

    DA1 -.-> PDA
    PDA --> Journal & Snapshots

    DA1 --> Filter & Agg
    Agg --> Fleet

    Coord --> Sharding
    Fleet --> Fleet

    RR --> Workers
    CH --> Workers
    BC --> Workers
```

## Concepts Covered

| # | Concept | Doc | Key File |
|---|---------|-----|----------|
| 1 | **Actor Hierarchy** | [01-actor-hierarchy.md](./01-actor-hierarchy.md) | `Actors/DeviceManagerActor.cs` |
| 2 | **Routing** (RoundRobin, ConsistentHash, Broadcast) | [02-routing-patterns.md](./02-routing-patterns.md) | `Routing/TelemetryRouterActor.cs` |
| 3 | **Persistence** (Event Sourcing + SQL) | [03-persistence-event-sourcing.md](./03-persistence-event-sourcing.md) | `Persistence/PersistentDeviceActor.cs` |
| 4 | **Pub/Sub** (Kafka + Redis) | [04-pubsub-kafka-redis.md](./04-pubsub-kafka-redis.md) | `PubSub/KafkaPubSubActor.cs` |
| 5 | **Streams** (Backpressure pipelines) | [05-streams-pipeline.md](./05-streams-pipeline.md) | `Streams/TelemetryStreamPipeline.cs` |
| 6 | **Coordination** (Sharding + Singleton) | [06-coordination-sharding.md](./06-coordination-sharding.md) | `Coordination/DeviceCoordinatorActor.cs` |
| 7 | **Mailbox** (FIFO, Priority, Bounded) | [07-mailbox-deep-dive.md](./07-mailbox-deep-dive.md) | `akka.hocon` |

## End-to-End Flow: Device Telemetry

```mermaid
sequenceDiagram
    participant Sensor as IoT Sensor
    participant Manager as DeviceManagerActor
    participant Group as DeviceGroupActor
    participant Device as DeviceActor
    participant Persist as PersistentDeviceActor
    participant Router as TelemetryRouter
    participant Stream as Akka Stream
    participant Kafka as KafkaPubSubActor
    participant Redis as RedisPubSubActor
    participant Fleet as FleetMonitorActor

    Note over Sensor,Fleet: 1. Registration
    Sensor->>Manager: RequestRegisterDevice
    Manager->>Group: Forward
    Group->>Device: Create child actor
    Group-->>Sensor: DeviceRegistered

    Note over Sensor,Fleet: 2. Telemetry Ingestion
    Sensor->>Device: RecordTelemetry(temp=85°C)
    Device->>Device: Store reading

    Note over Sensor,Fleet: 3. Alert Evaluation
    Device->>Group: DeviceAlert(Critical, "High temp!")
    Group->>Manager: Forward alert
    Manager->>Fleet: Global alert tracking

    Note over Sensor,Fleet: 4. Persistence
    Device->>Persist: TelemetryRecordedEvent
    Persist->>Persist: Journal.Persist(event)

    Note over Sensor,Fleet: 5. Pub/Sub Distribution
    Device->>Kafka: PublishTelemetry(iot.telemetry.building-a)
    Device->>Redis: PublishAlert(iot.alerts.building-a)

    Note over Sensor,Fleet: 6. Stream Processing
    Device->>Stream: TelemetryReading
    Stream->>Stream: Filter → Aggregate → Throttle
    Stream->>Fleet: AggregatedTelemetry

    Device-->>Sensor: TelemetryRecorded
```

## Project Structure

```
AkkaDotnetTutorial/
├── AkkaDotnetTutorial.sln
├── src/
│   ├── AkkaDotnetTutorial.Core/          ← All Akka.NET patterns
│   │   ├── Actors/                        ← Actor hierarchy
│   │   │   ├── DeviceActor.cs
│   │   │   ├── DeviceGroupActor.cs
│   │   │   ├── DeviceGroupQueryActor.cs
│   │   │   └── DeviceManagerActor.cs
│   │   ├── Routing/                       ← Router patterns
│   │   │   └── TelemetryRouterActor.cs
│   │   ├── Coordination/                  ← Cluster sharding & singleton
│   │   │   └── DeviceCoordinatorActor.cs
│   │   ├── PubSub/                        ← Kafka + Redis integration
│   │   │   ├── KafkaPubSubActor.cs
│   │   │   └── RedisPubSubActor.cs
│   │   ├── Persistence/                   ← Event sourcing with SQL
│   │   │   └── PersistentDeviceActor.cs
│   │   ├── Streams/                       ← Akka Streams pipelines
│   │   │   └── TelemetryStreamPipeline.cs
│   │   └── Messages/                      ← All message types
│   │       ├── DeviceMessages.cs
│   │       ├── PersistenceMessages.cs
│   │       └── PubSubMessages.cs
│   └── AkkaDotnetTutorial.Host/           ← Console app entry point
│       ├── Program.cs
│       └── akka.hocon
├── tests/
│   └── AkkaDotnetTutorial.Tests/          ← Unit tests with Akka.TestKit
│       ├── Actors/
│       ├── Routing/
│       └── Coordination/
└── docs/                                  ← This documentation
    ├── 00-architecture-overview.md
    ├── 01-actor-hierarchy.md
    ├── 02-routing-patterns.md
    ├── 03-persistence-event-sourcing.md
    ├── 04-pubsub-kafka-redis.md
    ├── 05-streams-pipeline.md
    ├── 06-coordination-sharding.md
    └── 07-mailbox-deep-dive.md
```

## Design Decisions

### Device Agnostic
The system doesn't know or care about specific IoT protocols (MQTT, CoAP, BLE). The `DeviceType` enum is for categorization only. Any device that can send a `RecordTelemetry` message works.

### Scale 10 → 1000 Devices
- **10 devices**: Single node, local actors, no clustering needed
- **100 devices**: Single node with routing pools for parallel processing
- **1000 devices**: Cluster sharding across 3-10 nodes with passivation

### Why Akka.NET for IoT?
1. **One actor per device** — natural mapping, isolated state
2. **Supervision** — device failures don't cascade
3. **Location transparency** — actors work the same locally or distributed
4. **Backpressure** — streams prevent telemetry floods
5. **Event sourcing** — full device history for compliance and debugging
