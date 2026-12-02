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
    /// <summary>The data stream of each device's readings over time, which Windlet.Api's job stats read; the same name as its <c>READINGS_HISTORY_STREAM</c>.</summary>
    [ConfigurationKeyName("READINGS_HISTORY_STREAM")]
    public string ReadingsHistoryStream { get; set; } = "windlet-readings-history";
    [ConfigurationKeyName("READINGS_HISTORY_DAYS")]
    public int ReadingsHistoryDays { get; set; } = 14;
    /// <summary>Where Windlet.Api publishes the jobs' logs (fan-out); the same name as its <c>LOGS_EXCHANGE</c>.</summary>
    [ConfigurationKeyName("LOGS_EXCHANGE")]
    public string LogsExchange { get; set; } = "windlet-logs";
    [ConfigurationKeyName("LOGS_QUEUE_NAME")]
    public string LogsQueueName { get; set; } = "windlet-telemetry-logs";
    /// <summary>The logs queue's bound in bytes: past it the oldest logs are dropped (drop-head), so an outage never loses the newest.</summary>
    [ConfigurationKeyName("LOGS_QUEUE_MAX_BYTES")]
    public long LogsQueueMaxBytes { get; set; } = 256L * 1024 * 1024;
    /// <summary>The data stream of the jobs' logs, which Windlet.Api's get-job-logs reads; the same name as its <c>LOGS_STREAM</c>.</summary>
    [ConfigurationKeyName("LOGS_STREAM")]
    public string LogsStream { get; set; } = "windlet-logs";
    [ConfigurationKeyName("LOGS_DAYS")]
    public int LogsDays { get; set; } = 7;
    /// <summary>The data stream of the jobs' windlet-training/1 lines, kept past their logs, which Windlet.Api's get-job-training reads; the same name as its <c>TRAINING_STREAM</c>.</summary>
    [ConfigurationKeyName("TRAINING_STREAM")]
    public string TrainingStream { get; set; } = "windlet-training";
    [ConfigurationKeyName("TRAINING_DAYS")]
    public int TrainingDays { get; set; } = 365;
    /// <summary>Where Windlet.Api publishes agent keys' uses (fan-out); the same name as its <c>KeyUsesExchange</c>.</summary>
    [ConfigurationKeyName("KEY_USES_EXCHANGE")]
    public string KeyUsesExchange { get; set; } = "windlet-key-uses";
    [ConfigurationKeyName("KEY_USES_QUEUE_NAME")]
    public string KeyUsesQueueName { get; set; } = "windlet-telemetry-key-uses";
    [ConfigurationKeyName("KEY_USES_QUEUE_MAX_LENGTH")]
    public int KeyUsesQueueMaxLength { get; set; } = 10000;
    /// <summary>The data stream of agent keys' uses, which Windlet.Api's get-account reads; the same name as its <c>KeyUsesStream</c>.</summary>
    [ConfigurationKeyName("KEY_USES_STREAM")]
    public string KeyUsesStream { get; set; } = "windlet-key-uses";
    [ConfigurationKeyName("KEY_USES_DAYS")]
    public int KeyUsesDays { get; set; } = 90;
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
        if (string.IsNullOrWhiteSpace(ReadingsHistoryStream)) problems.Add("READINGS_HISTORY_STREAM is empty");
        if (string.IsNullOrWhiteSpace(LogsExchange)) problems.Add("LOGS_EXCHANGE is empty");
        if (string.IsNullOrWhiteSpace(LogsQueueName)) problems.Add("LOGS_QUEUE_NAME is empty");
        if (string.IsNullOrWhiteSpace(LogsStream)) problems.Add("LOGS_STREAM is empty");
        if (string.IsNullOrWhiteSpace(TrainingStream)) problems.Add("TRAINING_STREAM is empty");
        if (TrainingDays < 1) problems.Add("TRAINING_DAYS must be at least 1");
        if (string.IsNullOrWhiteSpace(KeyUsesExchange)) problems.Add("KEY_USES_EXCHANGE is empty");
        if (string.IsNullOrWhiteSpace(KeyUsesQueueName)) problems.Add("KEY_USES_QUEUE_NAME is empty");
        if (string.IsNullOrWhiteSpace(KeyUsesStream)) problems.Add("KEY_USES_STREAM is empty");
        if (KeyUsesQueueMaxLength < 1) problems.Add("KEY_USES_QUEUE_MAX_LENGTH must be at least 1");
        if (KeyUsesDays < 1) problems.Add("KEY_USES_DAYS must be at least 1");
        if (QueueMaxLength < 1) problems.Add("QUEUE_MAX_LENGTH must be at least 1");
        if (LogsQueueMaxBytes < 1) problems.Add("LOGS_QUEUE_MAX_BYTES must be at least 1");
        if (ReadingsHistoryDays < 1) problems.Add("READINGS_HISTORY_DAYS must be at least 1");
        if (LogsDays < 1) problems.Add("LOGS_DAYS must be at least 1");
        if (Prefetch < 1) problems.Add("PREFETCH must be at least 1");
        if (PulseSeconds < 1) problems.Add("PULSE_SECONDS must be at least 1");
        if (CaughtUpBacklog < 0) problems.Add("CAUGHT_UP_BACKLOG must not be negative");
        return problems;
    }
}
