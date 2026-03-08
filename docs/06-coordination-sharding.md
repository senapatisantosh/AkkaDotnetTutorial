# Coordination — Cluster Sharding & Singleton

## Overview

When scaling beyond a single machine, Akka.NET Cluster features distribute actors across nodes:

- **Cluster Sharding**: distributes device actors across the cluster, routing messages automatically
- **Cluster Singleton**: ensures exactly one instance of a fleet-wide coordinator

## Cluster Sharding for IoT Devices

```mermaid
flowchart TB
    subgraph Node1["Node 1 (8081)"]
        S1[Shard 1]
        S2[Shard 2]
        S1 --- D1["device-001"]
        S1 --- D2["device-002"]
        S2 --- D3["device-003"]
    end

    subgraph Node2["Node 2 (8082)"]
        S3[Shard 3]
        S4[Shard 4]
        S3 --- D4["device-004"]
        S3 --- D5["device-005"]
        S4 --- D6["device-006"]
    end

    subgraph Node3["Node 3 (8083)"]
        S5[Shard 5]
        S5 --- D7["device-007"]
        S5 --- D8["device-008"]
    end

    Client([Client]) -->|"msg for device-004"| Node1
    Node1 -->|"Shard 3 is on Node 2"| Node2
    Node2 -->|"deliver to device-004"| D4
```

## Message Extraction

The `DeviceMessageExtractor` maps messages to entities and shards:

```mermaid
flowchart LR
    Msg["RecordTelemetry<br/>for device-042"]
    Extract["DeviceMessageExtractor"]
    EntityId["EntityId = 'device-042'"]
    ShardId["ShardId = hash('device-042') % 100"]

    Msg --> Extract
    Extract --> EntityId
    Extract --> ShardId
    ShardId --> Shard["Shard 42"]
    Shard --> Actor["DeviceActor 'device-042'"]
```

```mermaid
sequenceDiagram
    participant Client
    participant ShardRegion
    participant Coordinator as Shard Coordinator
    participant Shard
    participant Entity as DeviceActor

    Client->>ShardRegion: RecordTelemetry(deviceId="042")
    ShardRegion->>ShardRegion: Extract entityId="042", shardId=42

    alt Shard 42 not yet allocated
        ShardRegion->>Coordinator: Where is shard 42?
        Coordinator-->>ShardRegion: Allocate to this node
        ShardRegion->>Shard: Create Shard 42
    end

    alt Entity "042" not yet created
        Shard->>Entity: Create DeviceActor("042")
    end

    Shard->>Entity: Deliver RecordTelemetry
    Entity-->>Client: TelemetryRecorded
```

## Passivation (Idle Device Sleep)

```mermaid
sequenceDiagram
    participant Device as DeviceActor "042"
    participant Shard
    participant Memory as Heap Memory

    Note over Device: Last message 2 minutes ago

    Device->>Shard: Passivate (ReceiveTimeout)
    Shard->>Device: Stop
    Device->>Memory: State released ✓

    Note over Shard: Entity "042" removed from memory
    Note over Shard: Journal still has all events

    Note over Shard: ... time passes ...

    Shard->>Device: New message arrives → recreate
    Device->>Device: Recover from journal
    Note over Device: Back online, state restored
```

**Why passivation matters for IoT:**
- 1000 devices but only 50 active at any time
- Idle devices consume zero memory
- Reactivation is transparent — caller doesn't know

## Cluster Singleton — Fleet Monitor

```mermaid
flowchart TB
    subgraph Node1["Node 1"]
        FM[FleetMonitorActor ★ ACTIVE]
    end

    subgraph Node2["Node 2"]
        FMP2["FleetMonitor (standby)"]
    end

    subgraph Node3["Node 3"]
        FMP3["FleetMonitor (standby)"]
    end

    DG1[DeviceGroup A] -->|alerts| FM
    DG2[DeviceGroup B] -->|alerts| FM
    DG3[DeviceGroup C] -->|alerts| FM

    Node1 -.->|"Node 1 goes down"| Node2
    FMP2 -.->|"Becomes active"| FM2["FleetMonitorActor ★ ACTIVE"]
```

```mermaid
sequenceDiagram
    participant Node1 as Node 1 (singleton host)
    participant FM as FleetMonitorActor
    participant Node2 as Node 2
    participant Node3 as Node 3

    Note over FM: Running on Node 1

    Node1--xNode1: Node 1 crashes!

    Node2->>Node2: Cluster detects failure
    Node3->>Node3: Cluster detects failure

    Note over Node2,Node3: Oldest node takes over

    Node2->>FM: Start FleetMonitorActor
    Note over FM: Singleton migrated to Node 2
    Note over FM: State rebuilt from persistence
```

## Scaling Guidelines

| Devices | Nodes | Shards | Strategy |
|---------|-------|--------|----------|
| 10-50 | 1 | N/A (single node) | Local actors, no clustering |
| 50-200 | 2-3 | 50 | Cluster sharding, passivation 5min |
| 200-1000 | 3-10 | 100 | Cluster sharding, passivation 2min |
| 1000+ | 10+ | 200+ | Multi-region, split by group |

## Source Files

| File | Purpose |
|------|---------|
| `src/.../Coordination/DeviceCoordinatorActor.cs` | Sharding setup and configuration |
| `src/.../Coordination/DeviceCoordinatorActor.cs` → `DeviceMessageExtractor` | Entity/shard ID extraction |
| `src/.../Coordination/DeviceCoordinatorActor.cs` → `FleetMonitorActor` | Cluster singleton for fleet monitoring |
| `src/AkkaDotnetTutorial.Host/akka.hocon` | Cluster configuration (commented) |
