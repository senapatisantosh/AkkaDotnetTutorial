using Akka.Actor;
using Akka.Event;
using StackExchange.Redis;
using AkkaDotnetTutorial.Core.Messages;
using System.Text.Json;

namespace AkkaDotnetTutorial.Core.PubSub;

/// <summary>
/// Integrates Akka actors with Redis Pub/Sub for low-latency, in-cluster messaging.
///
/// Redis vs Kafka for IoT:
///   - Redis Pub/Sub: fire-and-forget, ultra-low latency (~1ms), no persistence.
///     Use for: real-time dashboards, live alerts, command dispatch.
///   - Kafka: persistent, ordered, replayable.
///     Use for: audit logs, event sourcing, cross-service integration.
///
/// This actor subscribes to Redis channels and publishes messages.
/// </summary>
public sealed class RedisPubSubActor : ReceiveActor
{
    private readonly ILoggingAdapter _log = Context.GetLogger();
    private ConnectionMultiplexer? _redis;
    private ISubscriber? _subscriber;
    private readonly bool _isConnected;

    public RedisPubSubActor(RedisSettings settings)
    {
        try
        {
            _redis = ConnectionMultiplexer.Connect(settings.ConnectionString);
            _subscriber = _redis.GetSubscriber();
            _isConnected = true;
            _log.Info("Redis connected to {0}", settings.ConnectionString);
        }
        catch (Exception ex)
        {
            _isConnected = false;
            _log.Warning("Redis unavailable — running in offline mode: {0}", ex.Message);
        }

        Receive<PublishTelemetry>(HandlePublishTelemetry);
        Receive<PublishAlert>(HandlePublishAlert);
        Receive<SubscribeToTopic>(HandleSubscribe);
        Receive<UnsubscribeFromTopic>(HandleUnsubscribe);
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

        PublishToRedis(msg.Topic, payload);
    }

    private void HandlePublishAlert(PublishAlert msg)
    {
        var payload = JsonSerializer.Serialize(msg.Alert);
        PublishToRedis(msg.Topic, payload);
    }

    private void HandleSubscribe(SubscribeToTopic msg)
    {
        if (!_isConnected || _subscriber == null)
        {
            _log.Debug("[OFFLINE] Would subscribe to {0}", msg.Topic);
            return;
        }

        var self = Self;
        var system = Context.System;

        _subscriber.Subscribe(RedisChannel.Pattern(msg.Topic), (channel, value) =>
        {
            self.Tell(new TopicMessage(channel!, value!, DateTime.UtcNow));
        });

        _log.Info("Subscribed to Redis channel: {0}", msg.Topic);
    }

    private void HandleUnsubscribe(UnsubscribeFromTopic msg)
    {
        if (!_isConnected || _subscriber == null) return;
        _subscriber.Unsubscribe(RedisChannel.Pattern(msg.Topic));
        _log.Info("Unsubscribed from Redis channel: {0}", msg.Topic);
    }

    private void PublishToRedis(string channel, string payload)
    {
        if (!_isConnected || _subscriber == null)
        {
            _log.Debug("[OFFLINE] Would publish to Redis {0}: {1}", channel, payload);
            return;
        }

        _subscriber.PublishAsync(RedisChannel.Literal(channel), payload).ContinueWith(task =>
        {
            if (task.IsFaulted)
                _log.Error(task.Exception, "Failed to publish to Redis channel {0}", channel);
        });
    }

    protected override void PostStop()
    {
        _redis?.Dispose();
        _log.Info("Redis connection disposed");
    }

    public static Props Props(RedisSettings settings) =>
        Akka.Actor.Props.Create(() => new RedisPubSubActor(settings));
}

public sealed record RedisSettings(string ConnectionString = "localhost:6379");
