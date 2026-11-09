using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Transport;

namespace Windlet.Telemetry.Host;

/// <summary>
/// The readings in their own index (<see cref="Settings.TelemetryIndex"/>), never the Synchroniser's: one document per node under
/// its id, its latest over the previous, and the pulse under <see cref="PulseId"/>. The index is made on the first write, with
/// the devices kept as text that is stored, not searched, and no replica: the next readings rebuild it within seconds. A write
/// refused for the document itself (a 400 that names its parsing, <see cref="DocumentRefusals"/>, or a 413) is
/// <see cref="StoreRefusedException"/>; anything else but an answer, a closed index's 400 included, is
/// <see cref="StoreUnavailableException"/>. Each device's samples are added to the history, a data stream of their own
/// (<see cref="Settings.ReadingsHistoryStream"/>), one document per node, device and reading, kept
/// <see cref="Settings.ReadingsHistoryDays"/> days.
/// </summary>
public sealed class ElasticTelemetryStore : ITelemetryStore
{
    public const string PulseId = "pulse";

    /// <summary>The errors of a 400 that are the document's own: written again, it is refused again.</summary>
    public static readonly IReadOnlySet<string> DocumentRefusals = new HashSet<string>(StringComparer.Ordinal)
        { "document_parsing_exception", "mapper_parsing_exception" };

    private readonly Settings _settings;
    private readonly ElasticsearchClient _client;
    private readonly ElasticStream _history;
    private volatile bool _indexReady;

    public ElasticTelemetryStore(Settings settings) : this(settings, Create(settings)) { }

    internal ElasticTelemetryStore(Settings settings, ElasticsearchClient client)
    {
        _settings = settings;
        _client = client;
        _history = new ElasticStream(client, settings.ReadingsHistoryStream, settings.ReadingsHistoryDays, HistoryProperties());
    }

    /// <summary>The history's fields: what Windlet.Api's job stats read, by node, device and time.</summary>
    internal static JsonObject HistoryProperties() => new()
    {
        ["@timestamp"] = new JsonObject { ["type"] = "date" },
        ["nodeId"] = new JsonObject { ["type"] = "keyword" },
        ["device"] = new JsonObject { ["type"] = "keyword" },
        ["utilisationPct"] = new JsonObject { ["type"] = "float" },
        ["memoryUsedBytes"] = new JsonObject { ["type"] = "long" },
        ["memoryTotalBytes"] = new JsonObject { ["type"] = "long" },
        ["powerW"] = new JsonObject { ["type"] = "float" },
        ["temperatureC"] = new JsonObject { ["type"] = "float" },
        ["energyJ"] = new JsonObject { ["type"] = "double" }
    };

    /// <summary>A node's, device's and reading's own id: the same reading added again is kept once.</summary>
    internal static string HistoryId(string nodeId, string device, DateTime at) => $"{nodeId}:{device}:{at.ToUniversalTime().Ticks}";

    internal static ElasticsearchClient Create(Settings settings)
    {
        var config = new ElasticsearchClientSettings(new Uri(settings.ElasticSearchLink))
            .ServerCertificateValidationCallback((_, _, _, _) => true);
        if (!string.IsNullOrEmpty(settings.ElasticSearchUsername))
            config = config.Authentication(new BasicAuthentication(settings.ElasticSearchUsername, settings.ElasticSearchPassword));
        return new ElasticsearchClient(config);
    }

    public Task KeepAsync(NodeReadings readings, CancellationToken cancellationToken) =>
        WriteAsync(new ReadingsDocument
        {
            NodeId = readings.NodeId, TenantId = readings.TenantId, Node = readings.Node, Driver = readings.Driver,
            DevicesJson = readings.DevicesJson, SettingsJson = readings.SettingsJson, ReceivedAt = readings.ReceivedAt, HostMemoryBytes = readings.HostMemoryBytes,
            Build = readings.Build, DownloadBytesPerSecond = readings.DownloadBytesPerSecond,
            DownloadMeasuredAt = readings.DownloadMeasuredAt, LinkMbps = readings.LinkMbps, FreeDiskBytes = readings.FreeDiskBytes,
            ImageBoundBytes = readings.ImageBoundBytes, ImageRoomBytes = readings.ImageRoomBytes, Draining = readings.Draining, JobNetwork = readings.JobNetwork, JobPort = readings.JobPort, JobLand = readings.JobLand, Contract = readings.Contract, FailedBuild = readings.FailedBuild
        }, readings.NodeId, cancellationToken);

    public Task AppendHistoryAsync(NodeReadings readings, CancellationToken cancellationToken) =>
        _history.AddAsync(readings.Samples.Select(s => (HistoryId(readings.NodeId, s.Device, readings.ReceivedAt), new HistoryDocument
        {
            Timestamp = readings.ReceivedAt, NodeId = readings.NodeId, Device = s.Device, UtilisationPct = s.UtilisationPct,
            MemoryUsedBytes = s.MemoryUsedBytes, MemoryTotalBytes = s.MemoryTotalBytes, PowerW = s.PowerW, TemperatureC = s.TemperatureC, EnergyJ = s.EnergyJ
        })).ToList(), cancellationToken);

    public Task PulseAsync(TelemetryPulse pulse, CancellationToken cancellationToken) =>
        WriteAsync(new PulseDocument { PulseAt = pulse.PulseAt, CaughtUp = pulse.CaughtUp }, PulseId, cancellationToken);

    private async Task WriteAsync<TDocument>(TDocument document, string id, CancellationToken cancellationToken)
    {
        await EnsureIndexAsync(cancellationToken);
        IndexResponse response;
        try { response = await _client.IndexAsync(new IndexRequest<TDocument>(document, _settings.TelemetryIndex, id), cancellationToken); }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw new StoreUnavailableException($"'{_settings.TelemetryIndex}' did not answer", ex); }
        if (!response.IsValidResponse && (response.ApiCallDetails.HttpStatusCode is 413
            || response.ApiCallDetails.HttpStatusCode is 400 && DocumentRefusals.Contains(response.ElasticsearchServerError?.Error?.Type ?? string.Empty)))
            throw new StoreRefusedException($"'{_settings.TelemetryIndex}' refused {id}: {Reason(response)}");
        if (!response.IsValidResponse)
            throw new StoreUnavailableException($"'{_settings.TelemetryIndex}' refused {id}: {Reason(response)}");
    }

    private async Task EnsureIndexAsync(CancellationToken cancellationToken)
    {
        if (_indexReady) return;
        try
        {
            var exists = await _client.Indices.ExistsAsync(_settings.TelemetryIndex, cancellationToken);
            var status = exists.ApiCallDetails.HttpStatusCode;
            if (status == 200) { _indexReady = true; return; }
            if (status != 404) throw new StoreUnavailableException($"'{_settings.TelemetryIndex}' could not be looked up: {Reason(exists)}");
            var created = await _client.Indices.CreateAsync(new CreateIndexRequest(_settings.TelemetryIndex)
            {
                Settings = new IndexSettings { NumberOfReplicas = 0 },
                Mappings = new TypeMapping
                {
                    Properties = new Properties
                    {
                        { "nodeId", new KeywordProperty() },
                        { "tenantId", new KeywordProperty() },
                        { "node", new KeywordProperty() },
                        { "driver", new KeywordProperty() },
                        { "devicesJson", new TextProperty { Index = false } },
                        { "settingsJson", new TextProperty { Index = false } },
                        { "receivedAt", new DateProperty() },
                        { "hostMemoryBytes", new LongNumberProperty() },
                        { "build", new KeywordProperty() },
                        { "downloadBytesPerSecond", new LongNumberProperty() },
                        { "downloadMeasuredAt", new DateProperty() },
                        { "linkMbps", new LongNumberProperty() },
                        { "freeDiskBytes", new LongNumberProperty() },
                        { "imageBoundBytes", new LongNumberProperty() },
                        { "imageRoomBytes", new LongNumberProperty() },
                        { "draining", new BooleanProperty() },
                        { "jobNetwork", new BooleanProperty() },
                        { "jobPort", new BooleanProperty() },
                        { "jobLand", new BooleanProperty() },
                        { "contract", new IntegerNumberProperty() },
                        { "failedBuild", new KeywordProperty() },
                        { "pulseAt", new DateProperty() },
                        { "caughtUp", new BooleanProperty() }
                    }
                }
            }, cancellationToken);
            if (!created.IsValidResponse && created.ElasticsearchServerError?.Error?.Type != "resource_already_exists_exception")
                throw new StoreUnavailableException($"'{_settings.TelemetryIndex}' could not be made: {Reason(created)}");
            _indexReady = true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not StoreUnavailableException)
        {
            throw new StoreUnavailableException($"'{_settings.TelemetryIndex}' did not answer", ex);
        }
    }

    private static string Reason(Elastic.Transport.Products.Elasticsearch.ElasticsearchResponse response) =>
        response.ElasticsearchServerError?.Error?.Reason ?? response.ApiCallDetails.HttpStatusCode?.ToString() ?? "no answer";

    internal sealed class ReadingsDocument
    {
        public string? NodeId { get; set; }
        public string? TenantId { get; set; }
        public string? Node { get; set; }
        public string? Driver { get; set; }
        public string? DevicesJson { get; set; }
        public string? SettingsJson { get; set; }
        public DateTime ReceivedAt { get; set; }
        public long? HostMemoryBytes { get; set; }
        public string? Build { get; set; }
        public long? DownloadBytesPerSecond { get; set; }
        public DateTime? DownloadMeasuredAt { get; set; }
        public long? LinkMbps { get; set; }
        public long? FreeDiskBytes { get; set; }
        public long? ImageBoundBytes { get; set; }
        public long? ImageRoomBytes { get; set; }
        public bool Draining { get; set; }
        public bool JobNetwork { get; set; }
        public bool JobPort { get; set; }
        public bool JobLand { get; set; }
        public int? Contract { get; set; }
        public string? FailedBuild { get; set; }
    }

    internal sealed class HistoryDocument
    {
        [JsonPropertyName("@timestamp")]
        public DateTime Timestamp { get; set; }
        public string? NodeId { get; set; }
        public string? Device { get; set; }
        public double? UtilisationPct { get; set; }
        public long? MemoryUsedBytes { get; set; }
        public long? MemoryTotalBytes { get; set; }
        public double? PowerW { get; set; }
        public double? TemperatureC { get; set; }
        public double? EnergyJ { get; set; }
    }

    internal sealed class PulseDocument
    {
        public DateTime PulseAt { get; set; }
        public bool CaughtUp { get; set; }
    }
}
