# Actor Hierarchy — Device Management

## Overview

The core of this system is a three-level actor hierarchy that models IoT device management. Each level has a distinct responsibility, creating a clean separation of concerns.

```
ActorSystem "iot-tutorial"
  └── DeviceManagerActor          ← Top: creates/manages groups
        ├── DeviceGroupActor "building-a"   ← Mid: manages devices in a group
        │     ├── DeviceActor "temp-sensor-01"   ← Leaf: owns device state
        │     ├── DeviceActor "humidity-01"
        │     └── DeviceActor "motion-01"
        ├── DeviceGroupActor "building-b"
        │     ├── DeviceActor "temp-sensor-03"
        │     └── DeviceActor "camera-01"
        └── DeviceGroupActor "warehouse"
              ├── DeviceActor "temp-sensor-04"
              └── DeviceActor "humidity-02"
```

## Device Registration Flow

```mermaid
sequenceDiagram
    participant Client
    participant Manager as DeviceManagerActor
    participant Group as DeviceGroupActor
    participant Device as DeviceActor

    Client->>Manager: RequestRegisterDevice(groupId, deviceId, deviceType)

    alt Group does not exist
        Manager->>Manager: Create DeviceGroupActor child
        Manager->>Group: Watch(groupActor)
    end

    Manager->>Group: Forward(RequestRegisterDevice)

    alt Device does not exist
        Group->>Device: Create DeviceActor child
        Group->>Device: Watch(deviceActor)
    end

    Group-->>Client: DeviceRegistered(groupId, deviceId)
```

## Telemetry Recording Flow

```mermaid
sequenceDiagram
    participant Sensor as IoT Sensor
    participant Device as DeviceActor
    participant Group as DeviceGroupActor
    participant Manager as DeviceManagerActor

    Sensor->>Device: RecordTelemetry(requestId, reading)
    Device->>Device: Store reading in memory
    Device->>Device: EvaluateAlertRules(reading)

    alt Temperature > 80°C
        Device->>Group: DeviceAlert(Critical)
        Group->>Manager: Forward(DeviceAlert)
        Manager->>Manager: Log global alert
    end

    Device-->>Sensor: TelemetryRecorded(requestId)
```

## Group-Level Query (Scatter-Gather Pattern)

```mermaid
sequenceDiagram
    participant Client
    participant Group as DeviceGroupActor
    participant Query as DeviceGroupQueryActor
    participant D1 as Device "sensor-01"
    participant D2 as Device "sensor-02"
    participant D3 as Device "humidity-01"

    Client->>Group: RequestAllTelemetry(requestId)
    Group->>Query: Create(deviceActors, timeout=5s)

    par Fan-out to all devices
        Query->>D1: RequestLatestTelemetry
        Query->>D2: RequestLatestTelemetry
        Query->>D3: RequestLatestTelemetry
    end

    D1-->>Query: ReplyLatestTelemetry(reading)
    D2-->>Query: ReplyLatestTelemetry(reading)

    alt D3 times out
        Query->>Query: Fill null for D3
    end

    Query-->>Client: ReplyAllTelemetry({sensor-01: reading, sensor-02: reading, humidity-01: null})
    Query->>Query: Context.Stop(Self)
```

## Supervision Strategy

```mermaid
flowchart TD
    Manager[DeviceManagerActor] -->|"SupervisorStrategy: OneForOne"| Group1[DeviceGroupActor]
    Manager -->|"SupervisorStrategy: OneForOne"| Group2[DeviceGroupActor]

    Group1 -->|"Restart on failure"| D1[DeviceActor]
    Group1 -->|"Restart on failure"| D2[DeviceActor]
    Group1 -->|"Restart on failure"| D3[DeviceActor]

    D1 -.->|"Crash!"| D1_restart[DeviceActor restarted]

    style D1 fill:#f66,stroke:#333
    style D1_restart fill:#6f6,stroke:#333
```

**Key points:**
- `OneForOne`: only the failed child restarts, siblings continue unaffected
- DeviceActor crashes don't affect other devices in the group
- DeviceGroupActor crashes restart the group but not other groups
- Terminated devices are automatically removed from their group's registry

## Source Files

| File | Purpose |
|------|---------|
| `src/.../Actors/DeviceActor.cs` | Leaf actor — per-device state and behavior |
| `src/.../Actors/DeviceGroupActor.cs` | Mid-tier — group management and queries |
| `src/.../Actors/DeviceGroupQueryActor.cs` | Short-lived scatter-gather query actor |
| `src/.../Actors/DeviceManagerActor.cs` | Top-level — group creation and global alerts |
| `src/.../Messages/DeviceMessages.cs` | All message types (commands, queries, responses) |
