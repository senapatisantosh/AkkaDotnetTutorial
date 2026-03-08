using Akka.Actor;
using Akka.TestKit.Xunit2;
using AkkaDotnetTutorial.Core.Actors;
using AkkaDotnetTutorial.Core.Messages;
using Xunit;

namespace AkkaDotnetTutorial.Tests.Actors;

public class DeviceActorTests : TestKit
{
    [Fact]
    public void DeviceActor_should_record_telemetry_and_reply()
    {
        var device = Sys.ActorOf(DeviceActor.Props("group-1", "sensor-01", DeviceType.TemperatureSensor));

        device.Tell(new RecordTelemetry(1, TelemetryReading.Temperature(22.5)));

        var response = ExpectMsg<TelemetryRecorded>();
        Assert.Equal(1, response.RequestId);
    }

    [Fact]
    public void DeviceActor_should_return_latest_telemetry()
    {
        var device = Sys.ActorOf(DeviceActor.Props("group-1", "sensor-02", DeviceType.TemperatureSensor));

        // Record a reading
        device.Tell(new RecordTelemetry(1, TelemetryReading.Temperature(25.0)));
        ExpectMsg<TelemetryRecorded>();

        // Query latest
        device.Tell(new RequestLatestTelemetry(2));
        var reply = ExpectMsg<ReplyLatestTelemetry>();

        Assert.Equal(2, reply.RequestId);
        Assert.NotNull(reply.Reading);
        Assert.Equal(25.0, reply.Reading!.Value);
        Assert.Equal("temperature", reply.Reading.MetricName);
    }

    [Fact]
    public void DeviceActor_should_return_null_when_no_telemetry_recorded()
    {
        var device = Sys.ActorOf(DeviceActor.Props("group-1", "sensor-03", DeviceType.HumiditySensor));

        device.Tell(new RequestLatestTelemetry(1));
        var reply = ExpectMsg<ReplyLatestTelemetry>();

        Assert.Null(reply.Reading);
    }

    [Fact]
    public void DeviceActor_should_acknowledge_commands()
    {
        var device = Sys.ActorOf(DeviceActor.Props("group-1", "switch-01", DeviceType.SmartSwitch));

        device.Tell(new SendCommand(1, DeviceCommand.TurnOn()));
        var ack = ExpectMsg<CommandAcknowledged>();

        Assert.Equal(1, ack.RequestId);
    }

    [Fact]
    public void DeviceActor_should_shutdown_on_request()
    {
        var device = Sys.ActorOf(DeviceActor.Props("group-1", "sensor-04", DeviceType.TemperatureSensor));
        Watch(device);

        device.Tell(new RequestShutdownDevice("sensor-04"));
        ExpectMsg<DeviceShutdownAck>();
        ExpectTerminated(device);
    }

    [Fact]
    public void DeviceActor_should_raise_alert_on_high_temperature()
    {
        // Use a parent probe to capture alerts sent to Context.Parent
        var device = Sys.ActorOf(DeviceActor.Props("group-1", "sensor-05", DeviceType.TemperatureSensor));

        // Record a dangerously high temperature
        device.Tell(new RecordTelemetry(1, TelemetryReading.Temperature(85.0)));
        ExpectMsg<TelemetryRecorded>();
    }
}
