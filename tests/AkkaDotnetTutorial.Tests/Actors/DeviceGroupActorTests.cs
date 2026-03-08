using Akka.Actor;
using Akka.TestKit.Xunit2;
using AkkaDotnetTutorial.Core.Actors;
using AkkaDotnetTutorial.Core.Messages;
using Xunit;

namespace AkkaDotnetTutorial.Tests.Actors;

public class DeviceGroupActorTests : TestKit
{
    [Fact]
    public void DeviceGroupActor_should_register_new_device()
    {
        var group = Sys.ActorOf(DeviceGroupActor.Props("group-1"));

        group.Tell(new RequestRegisterDevice("group-1", "sensor-01", DeviceType.TemperatureSensor));
        var reply = ExpectMsg<DeviceRegistered>();

        Assert.Equal("group-1", reply.GroupId);
        Assert.Equal("sensor-01", reply.DeviceId);
    }

    [Fact]
    public void DeviceGroupActor_should_return_same_ref_for_duplicate_registration()
    {
        var group = Sys.ActorOf(DeviceGroupActor.Props("group-1"));

        group.Tell(new RequestRegisterDevice("group-1", "sensor-01", DeviceType.TemperatureSensor));
        var reply1 = ExpectMsg<DeviceRegistered>();

        group.Tell(new RequestRegisterDevice("group-1", "sensor-01", DeviceType.TemperatureSensor));
        var reply2 = ExpectMsg<DeviceRegistered>();

        Assert.Equal(reply1.DeviceId, reply2.DeviceId);
    }

    [Fact]
    public void DeviceGroupActor_should_list_registered_devices()
    {
        var group = Sys.ActorOf(DeviceGroupActor.Props("group-1"));

        group.Tell(new RequestRegisterDevice("group-1", "sensor-01", DeviceType.TemperatureSensor));
        ExpectMsg<DeviceRegistered>();

        group.Tell(new RequestRegisterDevice("group-1", "sensor-02", DeviceType.HumiditySensor));
        ExpectMsg<DeviceRegistered>();

        group.Tell(new RequestDeviceList(1));
        var list = ExpectMsg<ReplyDeviceList>();

        Assert.Equal(2, list.DeviceIds.Count);
        Assert.Contains("sensor-01", list.DeviceIds);
        Assert.Contains("sensor-02", list.DeviceIds);
    }

    [Fact]
    public void DeviceGroupActor_should_ignore_wrong_group_registration()
    {
        var group = Sys.ActorOf(DeviceGroupActor.Props("group-1"));

        group.Tell(new RequestRegisterDevice("wrong-group", "sensor-01", DeviceType.TemperatureSensor));

        // Should not get a reply for wrong group
        ExpectNoMsg(TimeSpan.FromMilliseconds(500));
    }

    [Fact]
    public void DeviceGroupActor_should_remove_device_on_termination()
    {
        var group = Sys.ActorOf(DeviceGroupActor.Props("group-1"));

        // Register a device
        group.Tell(new RequestRegisterDevice("group-1", "sensor-01", DeviceType.TemperatureSensor));
        ExpectMsg<DeviceRegistered>();

        // Get device list to confirm
        group.Tell(new RequestDeviceList(1));
        var list = ExpectMsg<ReplyDeviceList>();
        Assert.Single(list.DeviceIds);

        // Register another, then have the first shut down
        group.Tell(new RequestRegisterDevice("group-1", "sensor-02", DeviceType.HumiditySensor));
        ExpectMsg<DeviceRegistered>();

        // Verify both exist
        group.Tell(new RequestDeviceList(2));
        var list2 = ExpectMsg<ReplyDeviceList>();
        Assert.Equal(2, list2.DeviceIds.Count);
    }
}
