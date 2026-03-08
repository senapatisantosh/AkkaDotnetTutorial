using Akka.Actor;
using Akka.Event;
using Confluent.Kafka;
using AkkaDotnetTutorial.Core.Messages;
using System.Text.Json;

namespace AkkaDotnetTutorial.Core.PubSub;

/// <summary>
/// Integrates Akka actors with Apache Kafka for cross-service pub/sub.
///
/// Architecture:
///   IoT Device → DeviceActor → KafkaPubSubActor → Kafka Topic → (external consumers)
///   Kafka Topic → KafkaConsumerActor → DeviceManagerActor → DeviceGroupActor → DeviceActor
///
/// Topics follow the convention: iot.{category}.{groupId}
///   e.g. iot.telemetry.building-a, iot.alerts.floor-3
///
/// This actor wraps Confluent.Kafka producer for outbound messages.
/// </summary>
public sealed class KafkaPubSubActor : ReceiveActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private readonly IProducer<string, string>? _producer;
    private readonly bool _isConnected;

    public KafkaPubSubActor(KafkaSettings settings)
    {
        try
        {
            var config = new ProducerConfig
            {
                BootstrapServers = settings.BootstrapServers,
                Acks = Acks.Leader,
                LingerMs = 5,
                BatchSize = 16384
            };
            _producer = new ProducerBuilder<string, string>(config).Build();
            _isConnected = true;
            _log.Info("Kafka producer connected to {0}", settings.BootstrapServers);
        }
        catch (Exception ex)
        {
            _isConnected = false;
            _log.Warning("Kafka unavailable — running in offline mode: {0}", ex.Message);
        }

        Receive<PublishTelemetry>(HandlePublishTelemetry);
        Receive<PublishAlert>(HandlePublishAlert);
        Receive<PublishCommand>(HandlePublishCommand);
    }

    private void HandlePublishTelemetry(PublishTelemetry msg)
    {
        var payload = JsonSerializer.Serialize(new
        {
            msg.DeviceId,
            msg.Reading.MetricName,
            msg.Reading.Value,
            msg.Reading.Unit,
            msg.Reading.Timestamp
        });

        PublishToKafka(msg.Topic, msg.DeviceId, payload);
    }

    private void HandlePublishAlert(PublishAlert msg)
    {
        var payload = JsonSerializer.Serialize(msg.Alert);
        PublishToKafka(msg.Topic, msg.Alert.DeviceId, payload);
    }

    private void HandlePublishCommand(PublishCommand msg)
    {
        var payload = JsonSerializer.Serialize(new
        {
            msg.DeviceId,
            msg.Command.Name,
            msg.Command.Parameters
        });

        PublishToKafka(msg.Topic, msg.DeviceId, payload);
    }

    private void PublishToKafka(string topic, string key, string payload)
    {
        if (!_isConnected || _producer == null)
        {
            _log.Debug("[OFFLINE] Would publish to {0}: key={1}, payload={2}", topic, key, payload);
            return;
        }

        _producer.ProduceAsync(topic, new Message<string, string>
        {
            Key = key,
            Value = payload
        }).ContinueWith(task =>
        {
            if (task.IsFaulted)
                _log.Error(task.Exception, "Failed to publish to Kafka topic {0}", topic);
            else
                _log.Debug("Published to {0} offset={1}", topic, task.Result.Offset);
        });
    }

    protected override void PostStop()
    {
        _producer?.Dispose();
        _log.Info("Kafka producer disposed");
    }

    public static Props Props(KafkaSettings settings) =>
        Akka.Actor.Props.Create(() => new KafkaPubSubActor(settings));
}

/// <summary>
/// Consumes messages from Kafka topics and feeds them into the actor system.
/// Runs a background consume loop on a dedicated thread.
/// </summary>
public sealed class KafkaConsumerActor : ReceiveActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private readonly IConsumer<string, string>? _consumer;
    private readonly CancellationTokenSource _cts = new();
    private readonly bool _isConnected;

    public KafkaConsumerActor(KafkaSettings settings, IActorRef targetActor, string[] topics)
    {
        try
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = settings.BootstrapServers,
                GroupId = settings.ConsumerGroupId,
                AutoOffsetReset = AutoOffsetReset.Latest,
                EnableAutoCommit = true
            };
            _consumer = new ConsumerBuilder<string, string>(config).Build();
            _consumer.Subscribe(topics);
            _isConnected = true;
            _log.Info("Kafka consumer subscribed to [{0}]", string.Join(", ", topics));
        }
        catch (Exception ex)
        {
            _isConnected = false;
            _log.Warning("Kafka consumer unavailable — running in offline mode: {0}", ex.Message);
        }

        Receive<ConsumeNext>(_ => ConsumeNextMessage(targetActor));
        Receive<StopConsuming>(_ =>
        {
            _cts.Cancel();
            Context.Stop(Self);
        });
    }

    protected override void PreStart()
    {
        if (_isConnected)
        {
            // Schedule periodic consume polling
            Context.System.Scheduler.ScheduleTellRepeatedly(
                TimeSpan.Zero,
                TimeSpan.FromMilliseconds(100),
                Self,
                new ConsumeNext(),
                ActorRefs.NoSender);
        }
    }

    private void ConsumeNextMessage(IActorRef targetActor)
    {
        if (!_isConnected || _consumer == null) return;

        try
        {
            var result = _consumer.Consume(TimeSpan.FromMilliseconds(50));
            if (result != null)
            {
                targetActor.Tell(new TopicMessage(result.Topic, result.Message.Value, DateTime.UtcNow));
            }
        }
        catch (ConsumeException ex)
        {
            _log.Warning("Kafka consume error: {0}", ex.Error.Reason);
        }
    }

    protected override void PostStop()
    {
        _cts.Cancel();
        _consumer?.Close();
        _consumer?.Dispose();
    }

    public static Props Props(KafkaSettings settings, IActorRef targetActor, string[] topics) =>
        Akka.Actor.Props.Create(() => new KafkaConsumerActor(settings, targetActor, topics));
}

public sealed record ConsumeNext;
public sealed record StopConsuming;

public sealed record KafkaSettings(
    string BootstrapServers = "localhost:9092",
    string ConsumerGroupId = "akka-iot-tutorial");
