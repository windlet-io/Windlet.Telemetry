using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Windlet.Telemetry;
using Windlet.Telemetry.Host;

namespace Tests;

/// <summary>
/// The store against a fake Elasticsearch: a node's readings under its id and the pulse under "pulse", in the fields Windlet.Api's
/// TelemetryDocument reads (camelCase, the devices one JSON string); the index made once, on the first write, with its mapping;
/// anything but an answer is "unavailable", never taken as written.
/// </summary>
public class ElasticTelemetryStoreTests
{
    private FakeElastic _elastic = null!;
    private ElasticTelemetryStore _store = null!;

    [SetUp]
    public void SetUp()
    {
        _elastic = new FakeElastic();
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://es.test:9200")),
            new HttpRequestInvoker((_, _) => _elastic)).EnableHttpCompression(false));
        _store = new ElasticTelemetryStore(new Settings { TelemetryIndex = "windlet-telemetry-test" }, client);
    }

    [TearDown]
    public void TearDown() => _elastic.Dispose();

    [Test]
    public async Task A_nodes_readings_are_written_under_its_id_in_the_fields_the_edge_reads()
    {
        await _store.KeepAsync(new NodeReadings(Message.NodeId, "t-1", "lab-a", "580.95", """[{"id":"gpu-0"}]""", new DateTime(2026, 10, 24, 8, 0, 0, DateTimeKind.Utc), 31586676736L), CancellationToken.None);

        Assert.That(_elastic.Requests[^1], Does.StartWith($"PUT /windlet-telemetry-test/_doc/{Message.NodeId}"));
        var doc = JsonNode.Parse(_elastic.Bodies[^1])!.AsObject();
        Assert.Multiple(() =>
        {
            Assert.That(doc["nodeId"]!.GetValue<string>(), Is.EqualTo(Message.NodeId));
            Assert.That((doc["tenantId"]!.GetValue<string>(), doc["node"]!.GetValue<string>(), doc["driver"]!.GetValue<string>()), Is.EqualTo(("t-1", "lab-a", "580.95")));
            Assert.That(doc["devicesJson"]!.GetValue<string>(), Is.EqualTo("""[{"id":"gpu-0"}]"""), "one string, as the edge parses it");
            Assert.That(doc["hostMemoryBytes"]!.GetValue<long>(), Is.EqualTo(31586676736L));
            Assert.That(DateTime.Parse(doc["receivedAt"]!.GetValue<string>()).ToUniversalTime(), Is.EqualTo(new DateTime(2026, 10, 24, 8, 0, 0, DateTimeKind.Utc)));
            Assert.That(doc.ContainsKey("pulseAt"), Is.False);
        });
    }

    [Test]
    public async Task The_pulse_is_written_under_its_own_id()
    {
        await _store.PulseAsync(new TelemetryPulse(new DateTime(2026, 10, 24, 8, 0, 10, DateTimeKind.Utc), true), CancellationToken.None);
        Assert.That(_elastic.Requests[^1], Does.StartWith("PUT /windlet-telemetry-test/_doc/pulse"));
        var doc = JsonNode.Parse(_elastic.Bodies[^1])!.AsObject();
        Assert.That(doc["caughtUp"]!.GetValue<bool>(), Is.True);
        Assert.That(DateTime.Parse(doc["pulseAt"]!.GetValue<string>()).ToUniversalTime(), Is.EqualTo(new DateTime(2026, 10, 24, 8, 0, 10, DateTimeKind.Utc)));
    }

    [Test]
    public async Task The_index_is_made_once_on_the_first_write_with_the_devices_stored_not_searched()
    {
        await _store.PulseAsync(new TelemetryPulse(DateTime.UtcNow, true), CancellationToken.None);
        await _store.PulseAsync(new TelemetryPulse(DateTime.UtcNow, true), CancellationToken.None);

        Assert.That(_elastic.Requests.Where(r => !r.Contains("/_doc/")), Is.EqualTo(new[] { "HEAD /windlet-telemetry-test", "PUT /windlet-telemetry-test" }));
        Assert.That(JsonNode.Parse(_elastic.Bodies[0])!["settings"]!.ToJsonString(), Does.Contain("\"number_of_replicas\":0"), "rebuilt by the next readings");
        var mapping = JsonNode.Parse(_elastic.Bodies[0])!["mappings"]!["properties"]!;
        Assert.That(mapping["devicesJson"]!["index"]!.GetValue<bool>(), Is.False);
        Assert.That(mapping["nodeId"]!["type"]!.GetValue<string>(), Is.EqualTo("keyword"));
        Assert.That(mapping["receivedAt"]!["type"]!.GetValue<string>(), Is.EqualTo("date"));
        Assert.That(mapping["hostMemoryBytes"]!["type"]!.GetValue<string>(), Is.EqualTo("long"));
    }

    [Test]
    public async Task An_index_already_there_is_not_made_again()
    {
        _elastic.IndexExists = true;
        await _store.PulseAsync(new TelemetryPulse(DateTime.UtcNow, true), CancellationToken.None);
        Assert.That(_elastic.Requests.Count(r => r == "PUT /windlet-telemetry-test"), Is.Zero);
    }

    [Test]
    public void A_store_that_does_not_answer_is_unavailable_and_the_index_is_looked_up_again()
    {
        _elastic.Failing = true;
        Assert.That(async () => await _store.KeepAsync(new NodeReadings(Message.NodeId, "t-1", "lab-a", null, "[]", DateTime.UtcNow), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>());
        _elastic.Failing = false;
        _elastic.IndexExists = true;
        _elastic.RefuseWrites = true;
        Assert.That(async () => await _store.PulseAsync(new TelemetryPulse(DateTime.UtcNow, true), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>(), "a write refused is not written");
        Assert.That(_elastic.Requests.Count(r => r.StartsWith("HEAD")), Is.EqualTo(2));
    }

    [Test]
    public void A_document_the_store_refuses_is_refused_not_unavailable()
    {
        _elastic.IndexExists = true;
        _elastic.BadDocument = true;
        Assert.That(async () => await _store.KeepAsync(new NodeReadings(Message.NodeId, "t-1", "lab-a", null, "[]", DateTime.UtcNow), CancellationToken.None),
            Throws.InstanceOf<StoreRefusedException>().With.Message.Contains("failed to parse"), "tried again, it would never land");
    }

    [Test]
    public void A_closed_index_is_unavailable_not_a_refusal()
    {
        _elastic.IndexExists = true;
        _elastic.ClosedIndex = true;
        Assert.That(async () => await _store.KeepAsync(new NodeReadings(Message.NodeId, "t-1", "lab-a", null, "[]", DateTime.UtcNow), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>(), "reopened, the same write lands: dropped, it would be lost");
    }

    private sealed class FakeElastic : HttpMessageHandler
    {
        public List<string> Requests { get; } = [];
        public List<string> Bodies { get; } = [];
        public bool Failing { get; set; }
        public bool IndexExists { get; set; }
        public bool RefuseWrites { get; set; }
        public bool BadDocument { get; set; }
        public bool ClosedIndex { get; set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            Requests.Add($"{request.Method} {request.RequestUri!.PathAndQuery}");
            if (request.Content is not null) Bodies.Add(await request.Content.ReadAsStringAsync(ct));
            if (Failing) return Answer(HttpStatusCode.InternalServerError, new JsonObject { ["error"] = "boom" });
            var path = request.RequestUri.AbsolutePath;
            if (request.Method == System.Net.Http.HttpMethod.Head)
            {
                var head = new HttpResponseMessage(IndexExists ? HttpStatusCode.OK : HttpStatusCode.NotFound) { Content = new ByteArrayContent([]) };
                head.Headers.Add("X-Elastic-Product", "Elasticsearch");
                return head;
            }
            if (!path.Contains("/_doc/"))
            {
                IndexExists = true;
                return Answer(HttpStatusCode.OK, new JsonObject { ["acknowledged"] = true, ["shards_acknowledged"] = true, ["index"] = path.Trim('/') });
            }
            if (ClosedIndex)
                return Answer(HttpStatusCode.BadRequest, new JsonObject { ["error"] = new JsonObject { ["type"] = "index_closed_exception", ["reason"] = "closed" }, ["status"] = 400 });
            if (BadDocument)
                return Answer(HttpStatusCode.BadRequest, new JsonObject { ["error"] = new JsonObject { ["type"] = "document_parsing_exception", ["reason"] = "failed to parse field [tenantId]" }, ["status"] = 400 });
            if (RefuseWrites)
                return Answer(HttpStatusCode.Forbidden, new JsonObject { ["error"] = new JsonObject { ["type"] = "cluster_block_exception", ["reason"] = "read-only" }, ["status"] = 403 });
            return Answer(HttpStatusCode.Created, new JsonObject
            {
                ["_index"] = "windlet-telemetry-test", ["_id"] = path[(path.LastIndexOf('/') + 1)..], ["_version"] = 1, ["result"] = "created",
                ["_shards"] = new JsonObject { ["total"] = 1, ["successful"] = 1, ["failed"] = 0 }, ["_seq_no"] = 0, ["_primary_term"] = 1
            });
        }

        private static HttpResponseMessage Answer(HttpStatusCode status, JsonObject body)
        {
            var response = new HttpResponseMessage(status) { Content = new StringContent(body.ToJsonString(), Encoding.UTF8, "application/json") };
            response.Headers.Add("X-Elastic-Product", "Elasticsearch");
            return response;
        }
    }
}
