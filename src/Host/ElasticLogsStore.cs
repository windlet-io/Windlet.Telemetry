using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Elastic.Clients.Elasticsearch;

namespace Windlet.Telemetry.Host;

/// <summary>
/// The jobs' logs in a data stream of their own (<see cref="Settings.LogsStream"/>), kept <see cref="Settings.LogsDays"/> days:
/// one document per chunk under <c>order:seq</c>, so a chunk sent twice is kept once, in the fields Windlet.Api's get-job-logs
/// reads (camelCase, the text stored, not searched).
/// </summary>
public sealed class ElasticLogsStore : ILogsStore
{
    private readonly ElasticStream _logs;

    public ElasticLogsStore(Settings settings) : this(settings, ElasticTelemetryStore.Create(settings)) { }

    internal ElasticLogsStore(Settings settings, ElasticsearchClient client) =>
        _logs = new ElasticStream(client, settings.LogsStream, settings.LogsDays, Properties());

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

    public Task KeepAsync(JobLogs logs, CancellationToken cancellationToken) =>
        _logs.AddAsync(logs.Chunks.Select(c => ($"{logs.Order}:{c.Seq}", new LogDocument
        {
            Timestamp = c.At, TenantId = logs.TenantId, Order = logs.Order, Seq = c.Seq, Stream = c.Output == LogOutput.Err ? "err" : "out",
            Text = c.Text, DroppedBytes = c.DroppedBytes, Last = c.Last
        })).ToList(), cancellationToken);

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
