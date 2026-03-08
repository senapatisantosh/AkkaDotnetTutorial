using Akka.Actor;
using Akka.TestKit.Xunit2;
using AkkaDotnetTutorial.Core.Actors;
using AkkaDotnetTutorial.Core.Messages;
using Xunit;

namespace AkkaDotnetTutorial.Tests.Actors;

public class DeviceManagerActorTests : TestKit
{
    [Fact]
    public void DeviceManagerActor_should_create_group_and_register_device()
    {
        var manager = Sys.ActorOf(DeviceManagerActor.Props(), "manager-1");

        manager.Tell(new RequestRegisterDevice("building-a", "sensor-01", DeviceType.TemperatureSensor));
        var reply = ExpectMsg<DeviceRegistered>();

        Assert.Equal("building-a", reply.GroupId);
        Assert.Equal("sensor-01", reply.DeviceId);
    }

    [Fact]
    public void DeviceManagerActor_should_reuse_existing_group()
    {
        var manager = Sys.ActorOf(DeviceManagerActor.Props(), "manager-2");

        manager.Tell(new RequestRegisterDevice("building-a", "sensor-01", DeviceType.TemperatureSensor));
        ExpectMsg<DeviceRegistered>();

        manager.Tell(new RequestRegisterDevice("building-a", "sensor-02", DeviceType.HumiditySensor));
        var reply = ExpectMsg<DeviceRegistered>();

        Assert.Equal("building-a", reply.GroupId);
        Assert.Equal("sensor-02", reply.DeviceId);
    }

    [Fact]
    public void DeviceManagerActor_should_create_separate_groups()
    {
        var manager = Sys.ActorOf(DeviceManagerActor.Props(), "manager-3");

        manager.Tell(new RequestRegisterDevice("building-a", "sensor-01", DeviceType.TemperatureSensor));
        var reply1 = ExpectMsg<DeviceRegistered>();

        manager.Tell(new RequestRegisterDevice("building-b", "sensor-02", DeviceType.TemperatureSensor));
        var reply2 = ExpectMsg<DeviceRegistered>();

        Assert.Equal("building-a", reply1.GroupId);
        Assert.Equal("building-b", reply2.GroupId);
    }

    [Fact]
    public void DeviceManagerActor_should_register_multiple_device_types()
    {
        var manager = Sys.ActorOf(DeviceManagerActor.Props(), "manager-4");

        var deviceTypes = new[]
        {
            ("temp-01", DeviceType.TemperatureSensor),
            ("humid-01", DeviceType.HumiditySensor),
            ("motion-01", DeviceType.MotionDetector),
            ("switch-01", DeviceType.SmartSwitch),
            ("camera-01", DeviceType.Camera),
            ("gateway-01", DeviceType.Gateway),
        };

        foreach (var (deviceId, deviceType) in deviceTypes)
        {
            manager.Tell(new RequestRegisterDevice("mixed-group", deviceId, deviceType));
            var reply = ExpectMsg<DeviceRegistered>();
            Assert.Equal(deviceId, reply.DeviceId);
        }
    }
}
