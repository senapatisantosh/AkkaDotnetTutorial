# Pub/Sub — Kafka + Redis Integration

## Overview

The system uses two pub/sub backends for different use cases:

| Backend | Latency | Persistence | Best For |
|---------|---------|-------------|----------|
| **Redis Pub/Sub** | ~1ms | No (fire-and-forget) | Real-time dashboards, live alerts, command dispatch |
| **Apache Kafka** | ~5-50ms | Yes (replayable) | Audit logs, event sourcing, cross-service integration |

## Architecture

```mermaid
flowchart TB
    subgraph ActorSystem["Akka.NET Actor System"]
        DM[DeviceManagerActor]
        DG[DeviceGroupActor]
        DA[DeviceActor]
        KP[KafkaPubSubActor]
        RP[RedisPubSubActor]
        KC[KafkaConsumerActor]
    end

    subgraph External["External Infrastructure"]
        Kafka[(Apache Kafka)]
        Redis[(Redis)]
    end

    subgraph Consumers["External Consumers"]
        Dashboard[Dashboard Service]
        Analytics[Analytics Pipeline]
        Alerts[Alert Service]
    end

    DA -->|telemetry| KP
    DA -->|alerts| RP
    KP -->|produce| Kafka
    RP -->|publish| Redis
    Kafka -->|consume| KC
    KC -->|TopicMessage| DM

    Kafka --> Analytics
    Redis --> Dashboard
    Redis --> Alerts
```

## Kafka Publish Flow

```mermaid
sequenceDiagram
    participant Device as DeviceActor
    participant Kafka as KafkaPubSubActor
    participant Broker as Kafka Broker
    participant Consumer as External Consumer

    Device->>Kafka: PublishTelemetry(topic, deviceId, reading)
    Kafka->>Kafka: Serialize to JSON
    Kafka->>Broker: ProduceAsync(topic, key=deviceId, value=json)
    Broker-->>Kafka: Offset confirmation

    Note over Broker: Messages persisted and replicated

    Broker->>Consumer: Poll → ConsumeResult
    Consumer->>Consumer: Process telemetry
```

## Redis Real-Time Alert Flow

```mermaid
sequenceDiagram
    participant Device as DeviceActor
    participant Redis as RedisPubSubActor
    participant Broker as Redis Server
    participant Dashboard as Dashboard

    Device->>Redis: PublishAlert(topic, alert)
    Redis->>Broker: PUBLISH iot.alerts.building-a "{...}"
    Broker->>Dashboard: Message on subscribed channel

    Note over Dashboard: ~1ms latency
    Note over Dashboard: Update UI in real-time
```

## Kafka Consumer → Actor System Flow

```mermaid
sequenceDiagram
    participant Broker as Kafka Broker
    participant Consumer as KafkaConsumerActor
    participant Manager as DeviceManagerActor
    participant Group as DeviceGroupActor

    loop Every 100ms
        Consumer->>Broker: Consume(timeout=50ms)
        Broker-->>Consumer: ConsumeResult
        Consumer->>Manager: TopicMessage(topic, payload)
        Manager->>Group: Forward to appropriate group
    end
```

## Topic Naming Convention

```
iot.telemetry.{groupId}     → Temperature, humidity readings
iot.alerts.{groupId}        → Warning and critical alerts
iot.commands.{deviceId}     → Commands sent TO devices

Examples:
  iot.telemetry.building-a
  iot.alerts.warehouse
  iot.commands.temp-sensor-01
```

## Offline Mode

Both Kafka and Redis actors gracefully degrade when brokers are unavailable:
- Connection failures are caught at startup
- Messages are logged locally instead of published
- No actor crashes — the system continues operating

## Source Files

| File | Purpose |
|------|---------|
| `src/.../PubSub/KafkaPubSubActor.cs` | Kafka producer actor |
| `src/.../PubSub/KafkaPubSubActor.cs` → `KafkaConsumerActor` | Kafka consumer actor |
| `src/.../PubSub/RedisPubSubActor.cs` | Redis pub/sub actor |
| `src/.../Messages/PubSubMessages.cs` | Pub/sub message types and topic conventions |
