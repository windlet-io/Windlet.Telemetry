using System.Text;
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
    public void The_edges_pulse_on_the_exchange_is_told_apart_from_a_reading_by_its_type()
    {
        Assert.That(ReadingsMessage.IsPulse("EdgePulse"), Is.True);
        Assert.That(ReadingsMessage.IsPulse("NodeReadings"), Is.False);
        Assert.That(ReadingsMessage.IsPulse(null), Is.False, "a message with no type is read as a reading");
    }
}
