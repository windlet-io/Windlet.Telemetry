using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Elastic.Clients.Elasticsearch;

namespace Windlet.Telemetry.Host;

/// <summary>
/// Agent keys' uses in a data stream of their own (<see cref="Settings.KeyUsesStream"/>), kept <see cref="Settings.KeyUsesDays"/> days:
/// one document per key and instant, so a use sent twice is kept once, in the fields Windlet.Api's get-account reads.
/// </summary>
public sealed class ElasticKeyUsesStore : IKeyUsesStore
{
    private readonly ElasticStream _uses;

    public ElasticKeyUsesStore(Settings settings) : this(settings, ElasticTelemetryStore.Create(settings)) { }

    internal ElasticKeyUsesStore(Settings settings, ElasticsearchClient client) =>
        _uses = new ElasticStream(client, settings.KeyUsesStream, settings.KeyUsesDays, Properties());

    internal static JsonObject Properties() => new()
    {
        ["@timestamp"] = new JsonObject { ["type"] = "date" },
        ["tenantId"] = new JsonObject { ["type"] = "keyword" },
        ["keyId"] = new JsonObject { ["type"] = "keyword" }
    };

    public Task KeepAsync(KeyUse use, CancellationToken cancellationToken) =>
        _uses.AddAsync([($"{use.TenantId}:{use.KeyId}:{use.UsedAt.ToUniversalTime().Ticks}", new KeyUseDocument
        {
            Timestamp = use.UsedAt, TenantId = use.TenantId, KeyId = use.KeyId
        })], cancellationToken);

    internal sealed class KeyUseDocument
    {
        [JsonPropertyName("@timestamp")]
        public DateTime Timestamp { get; set; }
        public string? TenantId { get; set; }
        public string? KeyId { get; set; }
    }
}
