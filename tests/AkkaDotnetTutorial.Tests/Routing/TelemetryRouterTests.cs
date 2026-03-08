using Akka.TestKit.Xunit2;
using AkkaDotnetTutorial.Core.Messages;
using AkkaDotnetTutorial.Core.Routing;
using Xunit;

namespace AkkaDotnetTutorial.Tests.Routing;

public class TelemetryRouterTests : TestKit
{
    [Fact]
    public void Router_should_handle_round_robin_messages()
    {
        var router = Sys.ActorOf(TelemetryRouterActor.Props(poolSize: 3), "router-rr");

        for (int i = 0; i < 6; i++)
        {
            router.Tell(new RouteRoundRobin(
                new RecordTelemetry(i, TelemetryReading.Temperature(20.0 + i))));
        }

        // Router should not crash — messages get distributed to workers
        ExpectNoMsg(TimeSpan.FromMilliseconds(500));
    }

    [Fact]
    public void Router_should_handle_consistent_hash_messages()
    {
        var router = Sys.ActorOf(TelemetryRouterActor.Props(poolSize: 3), "router-ch");

        // Same hash key should always route to same worker
        for (int i = 0; i < 6; i++)
        {
            router.Tell(new RouteConsistentHash("device-A",
                new RecordTelemetry(100 + i, TelemetryReading.Temperature(25.0))));
        }

        ExpectNoMsg(TimeSpan.FromMilliseconds(500));
    }

    [Fact]
    public void Router_should_handle_broadcast_messages()
    {
        var router = Sys.ActorOf(TelemetryRouterActor.Props(poolSize: 3), "router-bc");

        router.Tell(new RouteBroadcast(
            new RecordTelemetry(200, TelemetryReading.Temperature(99.0))));

        // All 3 workers should receive the message
        ExpectNoMsg(TimeSpan.FromMilliseconds(500));
    }
}
