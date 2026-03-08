using Akka.Actor;
using Akka.Configuration;
using Akka.Streams;
using Akka.Streams.Dsl;
using AkkaDotnetTutorial.Core.Actors;
using AkkaDotnetTutorial.Core.Coordination;
using AkkaDotnetTutorial.Core.Messages;
using AkkaDotnetTutorial.Core.PubSub;
using AkkaDotnetTutorial.Core.Routing;
using AkkaDotnetTutorial.Core.Streams;

// ──────────────────────────────────────────────
// Akka.NET IoT Tutorial — Console Host
// Demonstrates all major Akka.NET patterns in one flow.
// ──────────────────────────────────────────────

Console.WriteLine("=== Akka.NET IoT Tutorial ===");
Console.WriteLine();

// ── 1. Create the ActorSystem with HOCON config ──
var hocon = ConfigurationFactory.ParseString(await File.ReadAllTextAsync("akka.hocon"));
using var system = ActorSystem.Create("iot-tutorial", hocon);

Console.WriteLine("[1/6] ActorSystem 'iot-tutorial' created");

// ── 2. Create the Device Manager (top of hierarchy) ──
var deviceManager = system.ActorOf(DeviceManagerActor.Props(), "device-manager");
Console.WriteLine("[2/6] DeviceManager actor created");

// ── 3. Register devices across multiple groups ──
Console.WriteLine("[3/6] Registering IoT devices...");
Console.WriteLine();

var groups = new[]
{
    ("building-a", new[] {
        ("temp-sensor-01", DeviceType.TemperatureSensor),
        ("temp-sensor-02", DeviceType.TemperatureSensor),
        ("humidity-01", DeviceType.HumiditySensor),
        ("motion-01", DeviceType.MotionDetector),
        ("switch-01", DeviceType.SmartSwitch),
    }),
    ("building-b", new[] {
        ("temp-sensor-03", DeviceType.TemperatureSensor),
        ("camera-01", DeviceType.Camera),
        ("gateway-01", DeviceType.Gateway),
    }),
    ("warehouse", new[] {
        ("temp-sensor-04", DeviceType.TemperatureSensor),
        ("humidity-02", DeviceType.HumiditySensor),
        ("motion-02", DeviceType.MotionDetector),
    }),
};

foreach (var (groupId, devices) in groups)
{
    foreach (var (deviceId, deviceType) in devices)
    {
        var result = await deviceManager.Ask<DeviceRegistered>(
            new RequestRegisterDevice(groupId, deviceId, deviceType),
            TimeSpan.FromSeconds(5));
        Console.WriteLine($"  Registered: {result.GroupId}/{result.DeviceId}");
    }
}

Console.WriteLine();
Console.WriteLine($"  Total: {groups.Sum(g => g.Item2.Length)} devices across {groups.Length} groups");
Console.WriteLine();

// ── 4. Demonstrate Routing ──
Console.WriteLine("[4/6] Demonstrating routing patterns...");

var router = system.ActorOf(TelemetryRouterActor.Props(poolSize: 3), "telemetry-router");

// Round-robin: evenly distributes across workers
for (int i = 0; i < 6; i++)
{
    router.Tell(new RouteRoundRobin(
        new RecordTelemetry(i, TelemetryReading.Temperature(20.0 + i))));
}
Console.WriteLine("  Sent 6 readings via RoundRobin (distributed evenly across 3 workers)");

// Consistent-hash: same key always hits same worker
for (int i = 0; i < 6; i++)
{
    var deviceId = i % 2 == 0 ? "sensor-A" : "sensor-B";
    router.Tell(new RouteConsistentHash(deviceId,
        new RecordTelemetry(100 + i, TelemetryReading.Temperature(25.0 + i))));
}
Console.WriteLine("  Sent 6 readings via ConsistentHash (sensor-A and sensor-B each pin to one worker)");

// Broadcast: all workers get every message
router.Tell(new RouteBroadcast(
    new RecordTelemetry(200, TelemetryReading.Temperature(99.0))));
Console.WriteLine("  Sent 1 reading via Broadcast (all 3 workers receive it)");

Console.WriteLine();

// ── 5. Demonstrate Streams ──
Console.WriteLine("[5/6] Demonstrating Akka Streams pipeline...");

using var materializer = system.Materializer();

// Create a source from a list of simulated telemetry
var telemetryData = Enumerable.Range(1, 20).Select(i =>
    TelemetryReading.Temperature(18.0 + (i * 0.5)));

var source = Source.From(telemetryData);
var pipeline = TelemetryStreamPipeline.CreateFilterPipeline(source, system);
pipeline.Run(materializer);

// Wait a moment for async stream to process
await Task.Delay(2000);
Console.WriteLine("  Processed 20 temperature readings through filter pipeline");
Console.WriteLine();

// ── 6. Demonstrate Coordination Setup ──
Console.WriteLine("[6/6] Demonstrating coordination setup...");

var coordinator = system.ActorOf(DeviceCoordinatorActor.Props(), "coordinator");
var coordResult = await coordinator.Ask<CoordinationStarted>(
    new StartCoordination(), TimeSpan.FromSeconds(5));
Console.WriteLine("  Cluster sharding configuration logged (see logs above)");

var fleetMonitor = system.ActorOf(FleetMonitorActor.Props(), "fleet-monitor");
fleetMonitor.Tell(new DeviceAlert("temp-sensor-01", "building-a", AlertSeverity.Warning, "Test alert", DateTime.UtcNow));
var fleetStatus = await fleetMonitor.Ask<FleetStatus>(new RequestFleetStatus(), TimeSpan.FromSeconds(5));
Console.WriteLine($"  Fleet monitor tracking {fleetStatus.TotalAlerts} alerts across {fleetStatus.AlertsByGroup.Count} groups");

Console.WriteLine();

// ── Summary ──
Console.WriteLine("=== Tutorial Complete ===");
Console.WriteLine();
Console.WriteLine("Patterns demonstrated:");
Console.WriteLine("  - Actor Hierarchy: DeviceManager → DeviceGroup → Device");
Console.WriteLine("  - Message Passing: Ask/Tell, Scatter-Gather queries");
Console.WriteLine("  - Routing: RoundRobin, ConsistentHash, Broadcast");
Console.WriteLine("  - Streams: Filter pipeline with backpressure + throttling");
Console.WriteLine("  - Coordination: Cluster Sharding config, Singleton fleet monitor");
Console.WriteLine("  - Persistence: Event-sourced PersistentDeviceActor (see code)");
Console.WriteLine("  - Pub/Sub: Kafka + Redis actors (see code, need running brokers)");
Console.WriteLine();
Console.WriteLine("See /docs folder for architecture diagrams and detailed flows.");
Console.WriteLine();
Console.WriteLine("Press Enter to shut down the ActorSystem...");
Console.ReadLine();

await system.Terminate();
Console.WriteLine("ActorSystem terminated. Goodbye!");
