using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Elastic.Clients.Elasticsearch;

namespace Windlet.Telemetry.Host;

/// <summary>
/// The jobs' logs in a data stream of their own (<see cref="Settings.LogsStream"/>), kept <see cref="Settings.LogsDays"/> days, and their training lines in one of their own (<see cref="Settings.TrainingStream"/>) in the same fields, kept the days the logs say (<see cref="JobLogs.TrainingDays"/>; <see cref="TrainingDaysUntilTold"/> until they do):
/// one document per chunk under <c>order:seq</c>, so a chunk sent twice is kept once, in the fields Windlet.Api's get-job-logs
/// reads (camelCase, the text stored, not searched).
/// </summary>
public sealed class ElasticLogsStore : ILogsStore
{
    /// <summary>
    /// The same as Windlet.Api's default of its setting jobs.training_days (PlatformSettings.cs): kept by after a start, until the edge
    /// tells the value, which it does with each training line and end of run; a message that tells none moves nothing.
    /// </summary>
    internal const int TrainingDaysUntilTold = 365;

    private readonly ElasticStream _logs;
    private readonly ElasticStream _training;

    public ElasticLogsStore(Settings settings) : this(settings, ElasticTelemetryStore.Create(settings)) { }

    internal ElasticLogsStore(Settings settings, ElasticsearchClient client)
    {
        _logs = new ElasticStream(client, settings.LogsStream, settings.LogsDays, Properties());
        _training = new ElasticStream(client, settings.TrainingStream, TrainingDaysUntilTold, Properties());
    }

    internal static JsonObject Properties() => new()
    {
        ["@timestamp"] = new JsonObject { ["type"] = "date" },
        ["tenantId"] = new JsonObject { ["type"] = "keyword" },
        ["order"] = new JsonObject { ["type"] = "keyword" },
        ["seq"] = new JsonObject { ["type"] = "long" },
        ["stream"] = new JsonObject { ["type"] = "keyword" },
        ["text"] = new JsonObject { ["type"] = "text", ["index"] = false },
        ["droppedBytes"] = new JsonObject { ["type"] = "long" },
        ["last"] = new JsonObject { ["type"] = "boolean" }
    };

    public Task KeepAsync(JobLogs logs, CancellationToken cancellationToken) => AddAsync(_logs, logs, cancellationToken);

    public Task KeepTrainingAsync(JobLogs training, CancellationToken cancellationToken) => AddAsync(_training, training, cancellationToken, training.TrainingDays);

    private static Task AddAsync(ElasticStream stream, JobLogs logs, CancellationToken cancellationToken, int? keep = null) =>
        stream.AddAsync(logs.Chunks.Select(c => ($"{logs.Order}:{c.Seq}", new LogDocument
        {
            Timestamp = c.At, TenantId = logs.TenantId, Order = logs.Order, Seq = c.Seq, Stream = c.Output == LogOutput.Err ? "err" : "out",
            Text = c.Text, DroppedBytes = c.DroppedBytes, Last = c.Last
        })).ToList(), cancellationToken, keep);

    internal sealed class LogDocument
    {
        [JsonPropertyName("@timestamp")]
        public DateTime Timestamp { get; set; }
        public string? TenantId { get; set; }
        public string? Order { get; set; }
        public long Seq { get; set; }
        public string? Stream { get; set; }
        public string? Text { get; set; }
        public long DroppedBytes { get; set; }
        public bool Last { get; set; }
    }
}
