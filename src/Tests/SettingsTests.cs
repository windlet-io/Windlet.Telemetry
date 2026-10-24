using Windlet.Telemetry.Host;

namespace Tests;

/// <summary>The host refuses to start without its broker and its store, and its names match Windlet.Api's.</summary>
public class SettingsTests
{
    [Test]
    public void The_defaults_are_the_names_the_edge_publishes_to_and_reads_from()
    {
        var settings = new Settings();
        Assert.That((settings.ReadingsExchange, settings.TelemetryIndex, settings.QueueName), Is.EqualTo(("windlet-readings", "windlet-telemetry", "windlet-telemetry")));
        Assert.That(settings.Problems(), Is.EquivalentTo(new[] { "BUS_LINK is not set", "ElasticSearch_Link is not set" }));
    }

    [Test]
    public void Set_and_in_range_it_starts()
    {
        var settings = new Settings { BusLink = "amqp://127.0.0.1", ElasticSearchLink = "http://127.0.0.1:9200" };
        Assert.That(settings.Problems(), Is.Empty);
        settings.QueueMaxLength = 0;
        settings.PulseSeconds = 0;
        Assert.That(settings.Problems(), Is.EquivalentTo(new[] { "QUEUE_MAX_LENGTH must be at least 1", "PULSE_SECONDS must be at least 1" }));
    }

    [Test]
    public void The_queue_is_bounded_and_drops_its_oldest_first()
    {
        Assert.That(RabbitMqReadings.QueueArguments(new Settings { QueueMaxLength = 500 }),
            Is.EquivalentTo(new Dictionary<string, object?> { ["x-max-length"] = 500, ["x-overflow"] = "drop-head" }));
    }
}
