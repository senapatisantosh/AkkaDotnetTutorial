# Akka.NET IoT Tutorial

A comprehensive learning repository demonstrating Akka.NET patterns for IoT device management at scale (10 to 1000 devices).

## What You'll Learn

| Pattern | Description | File |
|---------|-------------|------|
| **Actor Hierarchy** | Manager → Group → Device supervision tree | `Actors/` |
| **Mailbox** | FIFO message queue, priority mailbox, bounded mailbox | `akka.hocon` |
| **Routing** | RoundRobin, ConsistentHash, Broadcast pools | `Routing/` |
| **Event Sourcing** | Akka.Persistence with SQL journal + snapshots | `Persistence/` |
| **Streams** | Backpressure-aware telemetry pipelines | `Streams/` |
| **Pub/Sub** | Kafka (persistent) + Redis (real-time) integration | `PubSub/` |
| **Cluster Sharding** | Distribute device actors across nodes | `Coordination/` |
| **Cluster Singleton** | Fleet-wide monitoring coordinator | `Coordination/` |

## Prerequisites

- [.NET 8 SDK](https://dotnet.microsoft.com/download/dotnet/8.0)
- (Optional) Docker for Kafka and Redis

## Quick Start

```bash
# Clone and build
git clone <this-repo>
cd AkkaDotnetTutorial
dotnet build

# Run the demo
dotnet run --project src/AkkaDotnetTutorial.Host

# Run tests
dotnet test
```

## Project Structure

```
src/AkkaDotnetTutorial.Core/     ← All Akka.NET patterns (actors, routing, streams, etc.)
src/AkkaDotnetTutorial.Host/     ← Console app that wires everything together
tests/AkkaDotnetTutorial.Tests/  ← Unit tests with Akka.TestKit
docs/                            ← Detailed docs with Mermaid sequence diagrams
```

## Documentation

Start with the [Architecture Overview](docs/00-architecture-overview.md), then explore each pattern:

1. [Actor Hierarchy](docs/01-actor-hierarchy.md) — supervision, registration, scatter-gather queries
2. [Routing Patterns](docs/02-routing-patterns.md) — load distribution strategies
3. [Persistence & Event Sourcing](docs/03-persistence-event-sourcing.md) — SQL journal, snapshots, recovery
4. [Pub/Sub with Kafka & Redis](docs/04-pubsub-kafka-redis.md) — cross-service messaging
5. [Akka Streams](docs/05-streams-pipeline.md) — backpressure pipelines for telemetry
6. [Cluster Sharding & Singleton](docs/06-coordination-sharding.md) — scaling across nodes
7. [Mailbox Deep Dive](docs/07-mailbox-deep-dive.md) — message ordering, priority, types

## Key Design Principles

- **Device agnostic** — works with any IoT protocol (MQTT, CoAP, HTTP, BLE)
- **One actor per device** — natural isolation, no shared mutable state
- **Graceful degradation** — Kafka/Redis unavailable? System continues locally
- **Scale from laptop to cluster** — same code, different configuration
