using Akka.Actor;
using Akka.TestKit.Xunit2;
using AkkaDotnetTutorial.Core.Coordination;
using AkkaDotnetTutorial.Core.Messages;
using Xunit;

namespace AkkaDotnetTutorial.Tests.Coordination;

public class FleetMonitorTests : TestKit
{
    [Fact]
    public void FleetMonitor_should_track_alerts()
    {
        var monitor = Sys.ActorOf(FleetMonitorActor.Props());

        monitor.Tell(new DeviceAlert("sensor-01", "building-a", AlertSeverity.Warning, "High temp", DateTime.UtcNow));
        monitor.Tell(new DeviceAlert("sensor-02", "building-a", AlertSeverity.Critical, "Very high temp", DateTime.UtcNow));
        monitor.Tell(new DeviceAlert("sensor-03", "building-b", AlertSeverity.Info, "Normal", DateTime.UtcNow));

        monitor.Tell(new RequestFleetStatus());
        var status = ExpectMsg<FleetStatus>();

        Assert.Equal(3, status.TotalAlerts);
        Assert.Equal(2, status.AlertsByGroup["building-a"]);
        Assert.Equal(1, status.AlertsByGroup["building-b"]);
    }

    [Fact]
    public void FleetMonitor_should_return_empty_status_initially()
    {
        var monitor = Sys.ActorOf(FleetMonitorActor.Props());

        monitor.Tell(new RequestFleetStatus());
        var status = ExpectMsg<FleetStatus>();

        Assert.Equal(0, status.TotalAlerts);
        Assert.Empty(status.AlertsByGroup);
    }
}
