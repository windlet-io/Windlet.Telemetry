using System.Text.Json.Nodes;
using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.Core.Bulk;
using Elastic.Transport;

namespace Windlet.Telemetry.Host;

/// <summary>
/// A data stream of the telemetry store, kept for <see cref="KeepDays"/>, which a write may move for all it holds: before its first write, its lifecycle policy (rolled
/// over daily, each index deleted <see cref="KeepDays"/> after its rollover, so a document is kept that long at least from when
/// it is written and a day more at most) and its index template (no replica, the mapping given) are put, which
/// makes the stream on that write; then documents are only ever added under their own id, so one written twice is kept once (a
/// 409 is "already kept"). A write refused for the document itself (a 400 that names its parsing, or a 413) is
/// <see cref="StoreRefusedException"/>; anything else but an answer is <see cref="StoreUnavailableException"/>, and the policy and
/// template are put again on the next write. Every write requires the data stream, so a store come back without its template
/// refuses it (a 404) rather than making a plain index of it.
/// </summary>
internal sealed class ElasticStream(ElasticsearchClient client, string name, int keepDays, JsonObject properties)
{
    private volatile bool _ready;
    private volatile int _keepDays = keepDays;

    public string Name => name;
    public int KeepDays => _keepDays;

    /// <summary>The lifecycle policy, under the stream's name.</summary>
    public JsonObject Policy() => new()
    {
        ["policy"] = new JsonObject
        {
            ["phases"] = new JsonObject
            {
                ["hot"] = new JsonObject { ["actions"] = new JsonObject { ["rollover"] = new JsonObject { ["max_age"] = "1d", ["max_primary_shard_size"] = "5gb" } } },
                ["delete"] = new JsonObject { ["min_age"] = $"{_keepDays}d", ["actions"] = new JsonObject { ["delete"] = new JsonObject() } }
            },
            ["_meta"] = new JsonObject { ["owner"] = "Windlet.Telemetry" }
        }
    };

    /// <summary>The index template, under the stream's name and matching it alone.</summary>
    public JsonObject Template() => new()
    {
        ["index_patterns"] = new JsonArray(name),
        ["data_stream"] = new JsonObject(),
        ["priority"] = 200,
        ["template"] = new JsonObject
        {
            ["settings"] = new JsonObject { ["number_of_replicas"] = 0, ["index.lifecycle.name"] = name },
            ["mappings"] = new JsonObject { ["dynamic"] = false, ["properties"] = properties.DeepClone() }
        },
        ["_meta"] = new JsonObject { ["owner"] = "Windlet.Telemetry" }
    };

    /// <summary>Adds the documents; <paramref name="keep"/>, when told, is the days the stream is kept from now on, what it already holds too.</summary>
    public async Task AddAsync<TDocument>(IReadOnlyList<(string Id, TDocument Document)> documents, CancellationToken cancellationToken, int? keep = null) where TDocument : class
    {
        if (documents.Count == 0) return;
        if (keep is { } days && days != _keepDays)
        {
            _keepDays = days;
            _ready = false;
        }
        await EnsureAsync(cancellationToken);
        var operations = new BulkOperationsCollection();
        foreach (var (id, document) in documents) operations.Add(new BulkCreateOperation<TDocument>(document) { Id = id });
        BulkResponse response;
        try { response = await client.BulkAsync(new BulkRequest(name) { Operations = operations, RequireDataStream = true }, cancellationToken); }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _ready = false;
            throw new StoreUnavailableException($"'{name}' did not answer", ex);
        }
        var status = response.ApiCallDetails.HttpStatusCode;
        if (status is 413) throw new StoreRefusedException($"'{name}' refused {documents.Count} documents: too large");
        if (status is not 200 || response.Items is null)
        {
            _ready = false;
            throw new StoreUnavailableException($"'{name}' refused {documents.Count} documents: {response.ElasticsearchServerError?.Error?.Reason ?? status?.ToString() ?? "no answer"}");
        }
        string? unavailable = null, refused = null;
        foreach (var item in response.Items)
        {
            if (item.Status is >= 200 and < 300 or 409) continue;
            var reason = $"{item.Id}: {item.Error?.Type} {item.Error?.Reason}";
            if (item.Status is 400 && ElasticTelemetryStore.DocumentRefusals.Contains(item.Error?.Type ?? string.Empty)) refused ??= reason;
            else unavailable ??= reason;
        }
        if (unavailable is not null)
        {
            _ready = false;
            throw new StoreUnavailableException($"'{name}' did not take every document ({unavailable})");
        }
        if (refused is not null) throw new StoreRefusedException($"'{name}' refused a document ({refused})");
    }

    private async Task EnsureAsync(CancellationToken cancellationToken)
    {
        if (_ready) return;
        await PutAsync($"/_ilm/policy/{name}", Policy(), "its lifecycle policy", cancellationToken);
        await PutAsync($"/_index_template/{name}", Template(), "its index template", cancellationToken);
        _ready = true;
    }

    private async Task PutAsync(string path, JsonObject body, string what, CancellationToken cancellationToken)
    {
        StringResponse response;
        try { response = await client.Transport.RequestAsync<StringResponse>(Elastic.Transport.HttpMethod.PUT, path, PostData.String(body.ToJsonString()), cancellationToken); }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw new StoreUnavailableException($"'{name}' did not answer", ex); }
        if (response.ApiCallDetails.HttpStatusCode is not 200)
            throw new StoreUnavailableException($"'{name}' could not have {what} put: {response.ApiCallDetails.HttpStatusCode?.ToString() ?? "no answer"} {response.Body}");
    }
}
