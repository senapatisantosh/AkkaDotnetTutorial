# Persistence — Event Sourcing with SQL

## Overview

`PersistentDeviceActor` uses Akka.Persistence to store every state change as an immutable event in a SQL journal. On restart (crash or redeployment), events are replayed to reconstruct state.

## Event Sourcing vs. CRUD

| Aspect | CRUD | Event Sourcing |
|--------|------|----------------|
| Storage | Current state only | Full history of changes |
| Recovery | Restore last known state | Replay all events |
| Audit | Need separate audit log | Events ARE the audit log |
| Debugging | "Why is the state wrong?" | "Show me every change" |
| Schema | Mutable rows | Append-only journal |

## Command → Event → State Flow

```mermaid
sequenceDiagram
    participant Client
    participant Actor as PersistentDeviceActor
    participant Journal as SQL Journal
    participant Snapshot as Snapshot Store

    Client->>Actor: RecordTelemetry(reading)

    Note over Actor: Validate command
    Actor->>Actor: Create TelemetryRecordedEvent

    Actor->>Journal: Persist(event)
    Journal-->>Actor: PersistenceSuccess

    Actor->>Actor: ApplyEvent(event) → update state

    alt Every 50 events
        Actor->>Snapshot: SaveSnapshot(state)
    end

    Actor-->>Client: TelemetryRecorded(requestId)
```

## Recovery Flow (After Crash/Restart)

```mermaid
sequenceDiagram
    participant System as ActorSystem
    participant Actor as PersistentDeviceActor
    participant Snapshot as Snapshot Store
    participant Journal as SQL Journal

    System->>Actor: Create (after crash)

    Actor->>Snapshot: Load latest snapshot
    Snapshot-->>Actor: DeviceStateSnapshot (event #200)
    Actor->>Actor: ApplySnapshot → state restored to event #200

    Actor->>Journal: Replay events #201 → #247

    loop For each event
        Journal-->>Actor: TelemetryRecordedEvent / CommandSentEvent
        Actor->>Actor: ApplyEvent → update state
    end

    Note over Actor: State fully recovered at event #247
    Note over Actor: Ready to process new commands
```

## State Model

```mermaid
classDiagram
    class DeviceState {
        +string DeviceId
        +string GroupId
        +DeviceType DeviceType
        +TelemetryReading? LastReading
        +DeviceCommand? LastCommand
        +bool IsOnline
        +DateTime LastSeen
        +long EventCount
        +ToSnapshot() DeviceStateSnapshot
    }

    class TelemetryRecordedEvent {
        +string DeviceId
        +TelemetryReading Reading
    }

    class CommandSentEvent {
        +string DeviceId
        +DeviceCommand Command
        +DateTime SentAt
    }

    class DeviceStateSnapshot {
        +string DeviceId
        +string GroupId
        +DeviceType DeviceType
        +TelemetryReading? LastReading
        +bool IsOnline
        +DateTime LastSeen
    }

    DeviceState ..> TelemetryRecordedEvent : applies
    DeviceState ..> CommandSentEvent : applies
    DeviceState ..> DeviceStateSnapshot : creates
```

## SQL Journal Schema

The journal table (auto-created by `Akka.Persistence.Sql`) stores:

```
┌──────────────┬──────────────┬───────────┬──────────┬───────────────────────┐
│ PersistenceId│ SequenceNr   │ Timestamp │ Manifest │ Payload (serialized)  │
├──────────────┼──────────────┼───────────┼──────────┼───────────────────────┤
│ device-a-01  │ 1            │ ...       │ ...      │ TelemetryRecordedEvent│
│ device-a-01  │ 2            │ ...       │ ...      │ TelemetryRecordedEvent│
│ device-a-01  │ 3            │ ...       │ ...      │ CommandSentEvent      │
│ device-b-02  │ 1            │ ...       │ ...      │ TelemetryRecordedEvent│
└──────────────┴──────────────┴───────────┴──────────┴───────────────────────┘
```

## Database Configuration

Configured in `akka.hocon`:

```hocon
akka.persistence.journal.sql {
    connection-string = "Data Source=iot-tutorial.db"
    provider-name = "SQLite"
    auto-initialize = true
}
```

Supported databases (via Akka.Persistence.Sql / Linq2Db):
- SQLite (default for tutorial)
- SQL Server
- PostgreSQL
- MySQL

## Source Files

| File | Purpose |
|------|---------|
| `src/.../Persistence/PersistentDeviceActor.cs` | Event-sourced actor with snapshot support |
| `src/.../Messages/PersistenceMessages.cs` | Event and snapshot types |
| `src/AkkaDotnetTutorial.Host/akka.hocon` | Persistence configuration |
