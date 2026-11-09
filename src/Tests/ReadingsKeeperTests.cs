using System.Text;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Windlet.Telemetry;

namespace Tests;

/// <summary>
/// A reading from the queue into the store: the node's latest kept under its id with its devices verbatim, a message that is no
/// reading dropped with its reason, and a store that does not answer tried again until the reading lands or the service stops.
/// </summary>
public class ReadingsKeeperTests
{
    private FakeStore _store = null!;
    private ListLogger<ReadingsKeeper> _log = null!;
    private ReadingsKeeper _keeper = null!;

    [SetUp]
    public void SetUp()
    {
        _store = new FakeStore();
        _log = new ListLogger<ReadingsKeeper>();
        _keeper = new ReadingsKeeper(_store, _log) { RetryDelays = [TimeSpan.FromMilliseconds(1)] };
    }

    [Test]
    public async Task A_reading_is_kept_as_the_nodes_latest_with_its_devices_verbatim()
    {
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        var later = Message.Reading(receivedAt: "2026-10-24T08:00:30.0000000Z");
        later["driver"] = null;
        Assert.That(await _keeper.HandleAsync(Message.Body(later), CancellationToken.None), Is.True);

        var kept = _store.Readings.Single().Value;
        Assert.Multiple(() =>
        {
            Assert.That((kept.NodeId, kept.TenantId, kept.Node, kept.Driver), Is.EqualTo((Message.NodeId, "t-1", "lab-a", (string?)null)), "the latest, whole");
            Assert.That(kept.ReceivedAt, Is.EqualTo(new DateTime(2026, 10, 24, 8, 0, 30, DateTimeKind.Utc)));
            Assert.That(kept.ReceivedAt.Kind, Is.EqualTo(DateTimeKind.Utc));
            Assert.That(kept.DevicesJson, Is.EqualTo("""[{"id":"gpu-0","name":"a device","availability":{"state":"free"}}]"""));
            Assert.That(kept.HostMemoryBytes, Is.Null, "a node that did not say what host memory it gives a job");
            Assert.That(kept.Build, Is.Null, "a node built before it said its build");
        });
    }

    [Test]
    public async Task The_host_memory_a_node_gives_each_job_is_kept_with_its_readings()
    {
        var reading = Message.Reading();
        reading["hostMemoryBytes"] = 31586676736L;
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        Assert.That(_store.Readings.Single().Value.HostMemoryBytes, Is.EqualTo(31586676736L));
    }

    [Test]
    public async Task The_build_of_the_node_is_kept_with_its_readings()
    {
        var reading = Message.Reading();
        reading["build"] = "9a2921af55229be51762db476cc1422b2b3bffb5";
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        Assert.That(_store.Readings.Single().Value.Build, Is.EqualTo("9a2921af55229be51762db476cc1422b2b3bffb5"));
    }

    [Test]
    public async Task A_reading_that_still_says_a_smallest_size_is_kept_the_field_ignored()
    {
        foreach (var said in new JsonNode?[] { "large", 3 })
        {
            _store.Readings.Clear();
            var reading = Message.Reading();
            reading["smallestSize"] = said;
            reading["smallestMemoryBytes"] = 21474836480L;
            Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True, $"smallestSize {said?.ToJsonString()}");
            Assert.That(_store.Readings.Single().Value.Node, Is.EqualTo("lab-a"));
        }
    }

    [Test]
    public async Task A_nodes_link_is_kept_as_it_said_it()
    {
        var reading = Message.Reading();
        reading["downloadBytesPerSecond"] = 12_500_000L;
        reading["downloadMeasuredAt"] = "2026-10-29T14:00:05Z";
        reading["linkMbps"] = 1000;
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        var kept = _store.Readings.Single().Value;
        Assert.That((kept.DownloadBytesPerSecond, kept.DownloadMeasuredAt, kept.LinkMbps),
            Is.EqualTo(((long?)12_500_000L, (DateTime?)new DateTime(2026, 10, 29, 14, 0, 5, DateTimeKind.Utc), (long?)1000L)));
        Assert.That(kept.DownloadMeasuredAt!.Value.Kind, Is.EqualTo(DateTimeKind.Utc));

        _store.Readings.Clear();
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        Assert.That((_store.Readings.Single().Value.DownloadBytesPerSecond, _store.Readings.Single().Value.LinkMbps), Is.EqualTo(((long?)null, (long?)null)), "a node that said none");
    }

    [Test]
    public async Task A_node_that_offers_a_port_is_kept_so_and_one_that_said_none_offers_none()
    {
        var reading = Message.Reading();
        reading["jobPort"] = true;
        reading["jobLand"] = true;
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        Assert.That(_store.Readings.Single().Value.JobPort, Is.True);
        Assert.That(_store.Readings.Single().Value.JobLand, Is.True);

        _store.Readings.Clear();
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        Assert.That(_store.Readings.Single().Value.JobPort, Is.False, "a node that said none");
    }

    [Test]
    public async Task A_node_that_offers_a_job_network_is_kept_so_and_one_that_said_none_offers_none()
    {
        var reading = Message.Reading();
        reading["jobNetwork"] = true;
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        Assert.That(_store.Readings.Single().Value.JobNetwork, Is.True);

        _store.Readings.Clear();
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        Assert.That(_store.Readings.Single().Value.JobNetwork, Is.False, "a node that said none");
    }

    [Test]
    public async Task A_node_draining_to_upgrade_itself_is_kept_so_and_one_that_said_none_is_not_draining()
    {
        var reading = Message.Reading();
        reading["draining"] = true;
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        Assert.That(_store.Readings.Single().Value.Draining, Is.True);

        _store.Readings.Clear();
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        Assert.That(_store.Readings.Single().Value.Draining, Is.False, "a node that said none");
    }

    [Test]
    public async Task A_nodes_contract_and_the_build_its_installer_put_back_are_kept_as_the_edge_said_them()
    {
        var reading = Message.Reading();
        reading["contract"] = 0;
        reading["held"] = true;
        reading["failedBuild"] = "0123456789abcdef0123456789abcdef01234567";
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        var kept = _store.Readings.Single().Value;
        Assert.That((kept.Contract, kept.FailedBuild), Is.EqualTo(((int?)0, "0123456789abcdef0123456789abcdef01234567")));

        _store.Readings.Clear();
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        Assert.That((_store.Readings.Single().Value.Contract, _store.Readings.Single().Value.FailedBuild), Is.EqualTo(((int?)null, (string?)null)), "a node that said none");
    }

    [Test]
    public async Task A_nodes_free_disk_and_the_largest_image_it_pulls_are_kept_as_it_said_them()
    {
        var reading = Message.Reading();
        reading["freeDiskBytes"] = 125_000_000_000L;
        reading["imageBoundBytes"] = 25L << 30;
        reading["imageRoomBytes"] = 5L << 30;
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        var kept = _store.Readings.Single().Value;
        Assert.That((kept.FreeDiskBytes, kept.ImageBoundBytes, kept.ImageRoomBytes), Is.EqualTo(((long?)125_000_000_000L, (long?)(25L << 30), (long?)(5L << 30))));

        _store.Readings.Clear();
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        Assert.That((_store.Readings.Single().Value.FreeDiskBytes, _store.Readings.Single().Value.ImageBoundBytes), Is.EqualTo(((long?)null, (long?)null)), "a node that said none");
    }

    [Test]
    public void What_a_node_says_of_its_settings_is_kept_verbatim_and_a_node_that_says_none_keeps_none()
    {
        const string said = """{"Values":{"WINDLET_CPUS":4},"Pinned":[],"Refused":[],"Waiting":false}""";
        var message = System.Text.Encoding.UTF8.GetBytes($$"""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"settings":{{said}},"receivedAt":"2026-10-24T08:00:00Z"}""");
        Assert.That(ReadingsMessage.TryRead(message, out var kept, out _), Is.True);
        Assert.That(kept!.SettingsJson, Is.EqualTo(said));

        var none = System.Text.Encoding.UTF8.GetBytes("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"receivedAt":"2026-10-24T08:00:00Z"}""");
        Assert.That(ReadingsMessage.TryRead(none, out var old, out _), Is.True);
        Assert.That(old!.SettingsJson, Is.Null);

        var damaged = System.Text.Encoding.UTF8.GetBytes("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"settings":"on","receivedAt":"2026-10-24T08:00:00Z"}""");
        Assert.That(ReadingsMessage.TryRead(damaged, out _, out var why), Is.False);
        Assert.That(why, Is.EqualTo("settings is not an object"));
    }

    [TestCase("not json", "not JSON")]
    [TestCase("[1,2]", "not a JSON object")]
    [TestCase("""{"tenantId":"t-1","nodeId":"pulse","node":"lab-a","devices":[],"receivedAt":"2026-10-24T08:00:00Z"}""", "nodeId")]
    [TestCase("""{"nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"receivedAt":"2026-10-24T08:00:00Z"}""", "tenantId")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","devices":[],"receivedAt":"2026-10-24T08:00:00Z"}""", "node is missing")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":{},"receivedAt":"2026-10-24T08:00:00Z"}""", "devices")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"receivedAt":"yesterday"}""", "receivedAt")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"hostMemoryBytes":"31586676736","receivedAt":"2026-10-24T08:00:00Z"}""", "hostMemoryBytes")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"hostMemoryBytes":3.5,"receivedAt":"2026-10-24T08:00:00Z"}""", "hostMemoryBytes")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"hostMemoryBytes":-1,"receivedAt":"2026-10-24T08:00:00Z"}""", "hostMemoryBytes")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"build":42,"receivedAt":"2026-10-24T08:00:00Z"}""", "build")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"downloadBytesPerSecond":-1,"receivedAt":"2026-10-24T08:00:00Z"}""", "downloadBytesPerSecond")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"linkMbps":"fast","receivedAt":"2026-10-24T08:00:00Z"}""", "linkMbps")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"freeDiskBytes":-1,"receivedAt":"2026-10-24T08:00:00Z"}""", "freeDiskBytes")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"imageBoundBytes":"25G","receivedAt":"2026-10-24T08:00:00Z"}""", "imageBoundBytes")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"imageRoomBytes":"5G","receivedAt":"2026-10-24T08:00:00Z"}""", "imageRoomBytes")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"draining":"yes","receivedAt":"2026-10-24T08:00:00Z"}""", "draining")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"jobNetwork":"yes","receivedAt":"2026-10-24T08:00:00Z"}""", "jobNetwork")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"jobPort":"yes","receivedAt":"2026-10-24T08:00:00Z"}""", "jobPort")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"jobLand":"yes","receivedAt":"2026-10-24T08:00:00Z"}""", "jobLand")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"contract":"2","receivedAt":"2026-10-24T08:00:00Z"}""", "contract")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"contract":2147483648,"receivedAt":"2026-10-24T08:00:00Z"}""", "contract")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"failedBuild":7,"receivedAt":"2026-10-24T08:00:00Z"}""", "failedBuild")]
    [TestCase("""{"tenantId":"t-1","nodeId":"6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b","node":"lab-a","devices":[],"downloadMeasuredAt":"yesterday","receivedAt":"2026-10-24T08:00:00Z"}""", "downloadMeasuredAt")]
    public async Task A_message_that_is_no_reading_is_dropped_with_its_reason_and_never_tried_again(string body, string why)
    {
        Assert.That(await _keeper.HandleAsync(Encoding.UTF8.GetBytes(body), CancellationToken.None), Is.False);
        Assert.That(_store.Writes, Is.Zero);
        var line = _log.Lines.Single();
        Assert.That(line.Level, Is.EqualTo(LogLevel.Warning));
        Assert.That(line.Message, Does.Contain(why));
    }

    [Test]
    public async Task A_store_that_does_not_answer_is_tried_again_until_the_reading_lands()
    {
        _store.Down = 3;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        Assert.That((_store.Writes, _store.Readings.Count), Is.EqualTo((4, 1)));
        Assert.That(_log.Lines.Count(l => l.Level == LogLevel.Error), Is.EqualTo(3));
    }

    [Test]
    public async Task A_reading_the_store_refuses_is_dropped_with_its_reason_and_the_next_one_is_kept()
    {
        _store.Refusing = true;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.False, "never tried again: it would hold every node behind it");
        Assert.That(_store.Writes, Is.EqualTo(1));
        Assert.That(_log.Lines.Single().Message, Does.Contain("refused").And.Contain("mapper_parsing_exception"));

        _store.Refusing = false;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        await _keeper.HandleAsync(Encoding.UTF8.GetBytes("not json"), CancellationToken.None);
        Assert.That(_keeper.TakeTally(), Is.EqualTo((1, 2)), "kept, and dropped (refused, and no reading)");
        Assert.That(_keeper.TakeTally(), Is.EqualTo((0, 0)), "counted again from the last ask");
    }

    [Test]
    public async Task A_reading_is_retrying_only_while_it_waits_to_be_tried_again()
    {
        _store.Down = int.MaxValue;
        using var stopping = new CancellationTokenSource();
        var trying = _keeper.HandleAsync(Message.Body(Message.Reading()), stopping.Token);
        while (_store.Writes == 0) await Task.Delay(1);
        Assert.That(_keeper.Retrying, Is.True);
        await stopping.CancelAsync();
        Assert.That(async () => await trying, Throws.InstanceOf<OperationCanceledException>());
        Assert.That(_keeper.Retrying, Is.False, "the reading left in hand goes back to the queue");

        _store.Down = 1;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);
        Assert.That(_keeper.Retrying, Is.False);
    }

    [Test]
    public void A_reading_still_being_tried_when_the_service_stops_is_not_taken_as_handled()
    {
        _store.Down = int.MaxValue;
        using var stopping = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
        Assert.That(async () => await _keeper.HandleAsync(Message.Body(Message.Reading()), stopping.Token), Throws.InstanceOf<OperationCanceledException>(),
            "the consumer leaves it unacknowledged for the next start");
        Assert.That(_store.Readings, Is.Empty);
    }

    [Test]
    public async Task Each_devices_sample_is_added_to_the_history_after_the_latest_and_a_mig_instance_keeps_its_memory_alone()
    {
        var reading = Message.Reading();
        reading["devices"] = new JsonArray(
            new JsonObject
            {
                ["id"] = "gpu-0", ["memory"] = new JsonObject { ["total_bytes"] = 48_000_000_000L, ["free_bytes"] = 8_000_000_000L },
                ["utilisation_pct"] = 92, ["power_w"] = 287.5, ["temperature_c"] = 61, ["energy_j"] = 123456.75
            },
            new JsonObject { ["id"] = "MIG-1", ["memory"] = new JsonObject { ["total_bytes"] = 10_000_000_000L, ["free_bytes"] = 9_000_000_000L }, ["utilisation_pct"] = null },
            new JsonObject { ["name"] = "a device with no id" });

        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);

        Assert.That(_store.History.Select(h => (h.NodeId, h.At)).Distinct(), Is.EqualTo(new[] { (Message.NodeId, new DateTime(2026, 10, 24, 8, 0, 0, DateTimeKind.Utc)) }));
        Assert.That(_store.History.Select(h => h.Sample), Is.EqualTo(new[]
        {
            new DeviceSample("gpu-0", 92, 40_000_000_000L, 48_000_000_000L, 287.5, 61, 123456.75),
            new DeviceSample("MIG-1", null, 1_000_000_000L, 10_000_000_000L, null, null, null)
        }), "the memory used is its total less its free; what a MIG instance cannot read is null; a device with no id has none");
    }

    [Test]
    public async Task A_history_the_store_does_not_take_is_let_go_with_its_reason_and_the_latest_still_kept()
    {
        _store.HistoryDown = true;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True, "the latest says whether the node is up");
        _store.HistoryDown = false;
        _store.HistoryRefusing = true;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None), Is.True);

        Assert.Multiple(() =>
        {
            Assert.That((_store.Writes, _store.HistoryWrites), Is.EqualTo((2, 2)), "never tried again: it would hold the latest of every node behind it");
            Assert.That(_store.Readings, Has.Count.EqualTo(1));
            Assert.That(_keeper.TakeTally(), Is.EqualTo((2, 0)), "kept, so the pulse is not behind");
            Assert.That(_log.Lines.Where(l => l.Level == LogLevel.Warning).Select(l => l.Message),
                Has.Exactly(2).Contains("without their history").And.Exactly(1).Contains("the history is down"));
        });
    }

    [Test]
    public async Task A_reading_with_no_device_writes_no_history()
    {
        var reading = Message.Reading();
        reading["devices"] = new JsonArray();
        Assert.That(await _keeper.HandleAsync(Message.Body(reading), CancellationToken.None), Is.True);
        Assert.That(_store.HistoryWrites, Is.Zero);
    }

    [Test]
    public void The_edges_pulse_on_the_exchange_is_told_apart_from_a_reading_by_its_type()
    {
        Assert.That(ReadingsMessage.IsPulse("EdgePulse"), Is.True);
        Assert.That(ReadingsMessage.IsPulse("NodeReadings"), Is.False);
        Assert.That(ReadingsMessage.IsPulse(null), Is.False, "a message with no type is read as a reading");
    }
}
