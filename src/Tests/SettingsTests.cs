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
    public void The_history_and_the_logs_default_to_the_names_the_edge_reads_and_their_days()
    {
        var settings = new Settings();
        Assert.That((settings.ReadingsHistoryStream, settings.ReadingsHistoryDays), Is.EqualTo(("windlet-readings-history", 14)));
        Assert.That((settings.LogsExchange, settings.LogsQueueName, settings.LogsStream, settings.LogsDays), Is.EqualTo(("windlet-logs", "windlet-telemetry-logs", "windlet-logs", 7)));
        Assert.That((settings.TrainingStream, settings.TrainingDays), Is.EqualTo(("windlet-training", 365)), "a run's training outlives its logs");
        Assert.That((settings.KeyUsesExchange, settings.KeyUsesQueueName, settings.KeyUsesStream, settings.KeyUsesDays), Is.EqualTo(("windlet-key-uses", "windlet-telemetry-key-uses", "windlet-key-uses", 90)));
        settings = new Settings { BusLink = "amqp://127.0.0.1", ElasticSearchLink = "http://127.0.0.1:9200", KeyUsesQueueMaxLength = 0, KeyUsesDays = 0, KeyUsesExchange = " ", KeyUsesQueueName = " ", KeyUsesStream = " " };
        Assert.That(settings.Problems(), Is.EquivalentTo(new[] { "KEY_USES_EXCHANGE is empty", "KEY_USES_QUEUE_NAME is empty", "KEY_USES_STREAM is empty", "KEY_USES_QUEUE_MAX_LENGTH must be at least 1", "KEY_USES_DAYS must be at least 1" }));
        settings = new Settings { BusLink = "amqp://127.0.0.1", ElasticSearchLink = "http://127.0.0.1:9200", LogsQueueMaxBytes = 0, LogsDays = 0, ReadingsHistoryDays = 0, LogsStream = " ", TrainingStream = " ", TrainingDays = 0 };
        Assert.That(settings.Problems(), Is.EquivalentTo(new[] { "LOGS_QUEUE_MAX_BYTES must be at least 1", "LOGS_DAYS must be at least 1", "READINGS_HISTORY_DAYS must be at least 1", "LOGS_STREAM is empty", "TRAINING_STREAM is empty", "TRAINING_DAYS must be at least 1" }));
    }

    [Test]
    public void The_key_uses_queue_is_bounded_by_count_and_drops_its_oldest_first()
    {
        Assert.That(RabbitMqKeyUses.QueueArguments(new Settings()),
            Is.EquivalentTo(new Dictionary<string, object?> { ["x-max-length"] = 10000, ["x-overflow"] = "drop-head" }));
    }

    [Test]
    public void The_logs_queue_is_bounded_by_bytes_and_drops_its_oldest_first()
    {
        Assert.That(RabbitMqLogs.QueueArguments(new Settings()),
            Is.EquivalentTo(new Dictionary<string, object?> { ["x-max-length-bytes"] = 268435456L, ["x-overflow"] = "drop-head" }));
    }

    [Test]
    public void The_queue_is_bounded_and_drops_its_oldest_first()
    {
        Assert.That(RabbitMqReadings.QueueArguments(new Settings { QueueMaxLength = 500 }),
            Is.EquivalentTo(new Dictionary<string, object?> { ["x-max-length"] = 500, ["x-overflow"] = "drop-head" }));
    }
}
