# Mailbox — The Foundation of Actor Safety

## Overview

Every actor has a **mailbox** — a queue that holds incoming messages. The mailbox is the mechanism that guarantees:
1. **No concurrent access** to actor state (one message at a time)
2. **Message ordering** (FIFO by default)
3. **Decoupled sender and receiver** (Tell is non-blocking)

## How a Mailbox Works

```mermaid
sequenceDiagram
    participant S1 as Sender 1
    participant S2 as Sender 2
    participant S3 as Sender 3
    participant MB as Mailbox (FIFO Queue)
    participant Actor as DeviceActor

    par Concurrent sends
        S1->>MB: RecordTelemetry(temp=22)
        S2->>MB: SendCommand(TurnOn)
        S3->>MB: RecordTelemetry(temp=23)
    end

    Note over MB: Messages queued in arrival order

    MB->>Actor: RecordTelemetry(temp=22)
    Note over Actor: Processing... (S2, S3 wait)
    Actor->>Actor: Update state

    MB->>Actor: SendCommand(TurnOn)
    Note over Actor: Processing... (S3 waits)
    Actor->>Actor: Execute command

    MB->>Actor: RecordTelemetry(temp=23)
    Actor->>Actor: Update state
```

## Mailbox Types

### 1. UnboundedMailbox (Default)

```
┌──────────────────────────────────────────────┐
│ Unbounded FIFO Queue                         │
│ [msg1] [msg2] [msg3] [msg4] ... [msgN]      │
│                                              │
│ ✓ No message loss                            │
│ ✗ Can grow unbounded (OOM risk)              │
│ Use: General purpose, most actors            │
└──────────────────────────────────────────────┘
```

### 2. BoundedMailbox

```
┌──────────────────────────────────────────────┐
│ Bounded FIFO Queue (capacity = 1000)         │
│ [msg1] [msg2] ... [msg1000]                  │
│                                              │
│ ✓ Memory-safe                                │
│ ✗ Blocks or drops when full                  │
│ Use: When you need backpressure on actors    │
└──────────────────────────────────────────────┘
```

### 3. Priority Mailbox

```mermaid
flowchart LR
    subgraph PriorityMailbox["Priority Mailbox"]
        HQ["High Priority Queue<br/>DeviceAlert (Critical)"]
        MQ["Medium Priority Queue<br/>RecordTelemetry"]
        LQ["Low Priority Queue<br/>RequestDeviceList"]
    end

    HQ -->|"processed first"| Actor[DeviceActor]
    MQ -->|"processed second"| Actor
    LQ -->|"processed last"| Actor
```

**IoT use case:** Alerts should be processed before routine telemetry readings.

## Tell vs Ask

```mermaid
sequenceDiagram
    participant Client
    participant Actor as DeviceActor

    Note over Client,Actor: Tell (fire-and-forget)
    Client->>Actor: actor.Tell(msg)
    Note over Client: Continues immediately
    Note over Actor: Processes when ready

    Note over Client,Actor: Ask (request-response)
    Client->>Actor: actor.Ask<Reply>(msg)
    Note over Client: Awaits response...
    Actor-->>Client: Reply
    Note over Client: Continues with result
```

**Guidelines:**
- **Tell** for commands, events, fire-and-forget operations (preferred)
- **Ask** for queries that need a response (use sparingly — creates a temporary actor + future)

## Message Ordering Guarantees

```mermaid
flowchart TB
    subgraph Guaranteed["✓ Guaranteed Order"]
        A1[Actor A] -->|"msg1, msg2, msg3"| B1[Actor B]
        Note1["A→B: messages arrive in send order"]
    end

    subgraph NotGuaranteed["✗ No Cross-Sender Guarantee"]
        A2[Actor A] -->|"msg1"| B2[Actor B]
        C2[Actor C] -->|"msg2"| B2
        Note2["A→B and C→B:<br/>no ordering between A's and C's messages"]
    end
```

## HOCON Configuration

```hocon
akka.actor {
    # Default for all actors
    default-mailbox {
        mailbox-type = "Akka.Dispatch.UnboundedMailbox, Akka"
    }

    # Named mailbox for specific actors
    priority-mailbox {
        mailbox-type = "Akka.Dispatch.UnboundedPriorityMailbox, Akka"
    }
}
```

Assign a custom mailbox to an actor:
```csharp
var props = Props.Create<MyActor>().WithMailbox("priority-mailbox");
```

## Source Files

| File | Purpose |
|------|---------|
| `src/AkkaDotnetTutorial.Host/akka.hocon` | Mailbox configuration |
| `src/.../Actors/DeviceActor.cs` | Uses default unbounded mailbox |
