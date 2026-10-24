using Microsoft.Extensions.Configuration;

namespace Windlet.Telemetry.Host;

/// <summary>
/// What the host needs, from the environment or from the Development placeholders in appsettings.Development.json: never a
/// value committed for production. The keys are the environment variables' names, the same as Windlet.Api's.
/// </summary>
public sealed class Settings
{
    [ConfigurationKeyName("BUS_LINK")]
    public string BusLink { get; set; } = string.Empty;
    [ConfigurationKeyName("ElasticSearch_Link")]
    public string ElasticSearchLink { get; set; } = string.Empty;
    public string ElasticSearchUsername { get; set; } = string.Empty;
    public string ElasticSearchPassword { get; set; } = string.Empty;
    /// <summary>Where Windlet.Api publishes the readings (fan-out); the same name as its <c>ReadingsExchange</c>.</summary>
    [ConfigurationKeyName("READINGS_EXCHANGE")]
    public string ReadingsExchange { get; set; } = "windlet-readings";
    [ConfigurationKeyName("QUEUE_NAME")]
    public string QueueName { get; set; } = "windlet-telemetry";
    /// <summary>The queue's bound: past it the oldest readings are dropped (drop-head), so an outage never loses the newest.</summary>
    [ConfigurationKeyName("QUEUE_MAX_LENGTH")]
    public int QueueMaxLength { get; set; } = 10000;
    [ConfigurationKeyName("PREFETCH")]
    public ushort Prefetch { get; set; } = 50;
    /// <summary>The index Windlet.Api reads the readings and the pulse from; the same name as its <c>TelemetryElasticSearchIndex</c>.</summary>
    [ConfigurationKeyName("TELEMETRY_INDEX")]
    public string TelemetryIndex { get; set; } = "windlet-telemetry";
    [ConfigurationKeyName("PULSE_SECONDS")]
    public int PulseSeconds { get; set; } = 10;
    /// <summary>The readings that may wait on the queue while the telemetry still says it is caught up.</summary>
    [ConfigurationKeyName("CAUGHT_UP_BACKLOG")]
    public long CaughtUpBacklog { get; set; } = 100;

    /// <summary>What is missing or out of range, by its key; the host refuses to start while any is.</summary>
    public IReadOnlyList<string> Problems()
    {
        var problems = new List<string>();
        if (string.IsNullOrWhiteSpace(BusLink)) problems.Add("BUS_LINK is not set");
        if (string.IsNullOrWhiteSpace(ElasticSearchLink)) problems.Add("ElasticSearch_Link is not set");
        if (string.IsNullOrWhiteSpace(ReadingsExchange)) problems.Add("READINGS_EXCHANGE is empty");
        if (string.IsNullOrWhiteSpace(QueueName)) problems.Add("QUEUE_NAME is empty");
        if (string.IsNullOrWhiteSpace(TelemetryIndex)) problems.Add("TELEMETRY_INDEX is empty");
        if (QueueMaxLength < 1) problems.Add("QUEUE_MAX_LENGTH must be at least 1");
        if (Prefetch < 1) problems.Add("PREFETCH must be at least 1");
        if (PulseSeconds < 1) problems.Add("PULSE_SECONDS must be at least 1");
        if (CaughtUpBacklog < 0) problems.Add("CAUGHT_UP_BACKLOG must not be negative");
        return problems;
    }
}
