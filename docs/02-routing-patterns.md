# Routing Patterns — Distributing Work

## Overview

Akka.NET routers distribute messages across a pool of worker actors. This is critical for IoT systems processing thousands of telemetry readings per second.

## Three Routing Strategies

### 1. Round-Robin

```mermaid
sequenceDiagram
    participant Router as TelemetryRouterActor
    participant W1 as Worker 1
    participant W2 as Worker 2
    participant W3 as Worker 3

    Router->>W1: Message 1 (temp=20°C)
    Router->>W2: Message 2 (temp=21°C)
    Router->>W3: Message 3 (temp=22°C)
    Router->>W1: Message 4 (temp=23°C)
    Router->>W2: Message 5 (temp=24°C)
    Router->>W3: Message 6 (temp=25°C)

    Note over W1,W3: Each worker gets exactly 2 messages
```

**When to use:** Stateless processing where any worker can handle any message. Load is distributed evenly.

**IoT example:** Writing telemetry to a time-series database — any worker can write any reading.

### 2. Consistent Hash

```mermaid
sequenceDiagram
    participant Router as TelemetryRouterActor
    participant W1 as Worker 1
    participant W2 as Worker 2
    participant W3 as Worker 3

    Note over Router: hash("sensor-A") → Worker 1
    Note over Router: hash("sensor-B") → Worker 3

    Router->>W1: sensor-A: temp=25°C
    Router->>W3: sensor-B: temp=22°C
    Router->>W1: sensor-A: temp=26°C
    Router->>W3: sensor-B: temp=23°C
    Router->>W1: sensor-A: temp=24°C
    Router->>W3: sensor-B: temp=21°C

    Note over W1: Always handles sensor-A
    Note over W3: Always handles sensor-B
```

**When to use:** When you need per-key state affinity. Same key always routes to the same worker.

**IoT example:** Computing rolling averages per device — the worker accumulates readings for "its" devices.

### 3. Broadcast

```mermaid
sequenceDiagram
    participant Router as TelemetryRouterActor
    participant W1 as Worker 1
    participant W2 as Worker 2
    participant W3 as Worker 3

    Router->>W1: "Config update: threshold=80"
    Router->>W2: "Config update: threshold=80"
    Router->>W3: "Config update: threshold=80"

    Note over W1,W3: ALL workers receive the same message
```

**When to use:** When every worker needs to see every message.

**IoT example:** Pushing configuration changes, cache invalidation, "stop all" commands.

## How Routing Works Internally

```mermaid
flowchart LR
    Client([Client]) --> Router{TelemetryRouterActor}

    Router -->|RouteRoundRobin| RR[RoundRobinPool]
    Router -->|RouteConsistentHash| CH[ConsistentHashingPool]
    Router -->|RouteBroadcast| BC[BroadcastPool]

    RR --> W1[Worker 1]
    RR --> W2[Worker 2]
    RR --> W3[Worker 3]

    CH --> W4[Worker 4]
    CH --> W5[Worker 5]
    CH --> W6[Worker 6]

    BC --> W7[Worker 7]
    BC --> W8[Worker 8]
    BC --> W9[Worker 9]
```

## Configuration

Routers can be configured via code or HOCON:

```hocon
akka.actor.deployment {
    /telemetry-router/round-robin-pool {
        router = round-robin-pool
        nr-of-instances = 5
    }
}
```

## Source Files

| File | Purpose |
|------|---------|
| `src/.../Routing/TelemetryRouterActor.cs` | Router actor with all three strategies |
| `src/.../Routing/TelemetryRouterActor.cs` → `TelemetryWorkerActor` | Stateless worker |
| `src/AkkaDotnetTutorial.Host/akka.hocon` | HOCON router deployment config |
