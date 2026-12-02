using System.Net;
using System.Text.Json.Nodes;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Windlet.Telemetry;
using Windlet.Telemetry.Host;

namespace Tests;

/// <summary>
/// The readings history and the jobs' logs against a fake Elasticsearch: each a data stream whose lifecycle policy (deleted after
/// its days) and template (no replica, its mapping) are put once, before its first write; documents only added, under their own
/// id, in the fields Windlet.Api reads; one already there is kept, a document refused for itself is refused, anything else is
/// unavailable and puts the policy and template again.
/// </summary>
public class ElasticStreamTests
{
    private static readonly DateTime At = new(2026, 10, 25, 9, 0, 0, DateTimeKind.Utc);
    private FakeElastic _elastic = null!;
    private ElasticTelemetryStore _readings = null!;
    private ElasticLogsStore _logs = null!;
    private ElasticKeyUsesStore _keyUses = null!;

    [SetUp]
    public void SetUp()
    {
        _elastic = new FakeElastic { IndexExists = true };
        var client = new ElasticsearchClient(new ElasticsearchClientSettings(new SingleNodePool(new Uri("http://es.test:9200")),
            new HttpRequestInvoker((_, _) => _elastic)).EnableHttpCompression(false));
        var settings = new Settings { TelemetryIndex = "windlet-telemetry-test", ReadingsHistoryStream = "windlet-readings-history-test", KeyUsesStream = "windlet-key-uses-test", LogsStream = "windlet-logs-test", TrainingStream = "windlet-training-test" };
        _readings = new ElasticTelemetryStore(settings, client);
        _logs = new ElasticLogsStore(settings, client);
        _keyUses = new ElasticKeyUsesStore(settings, client);
    }

    [TearDown]
    public void TearDown() => _elastic.Dispose();

    private static NodeReadings Reading(params DeviceSample[] samples) =>
        new(Message.NodeId, "t-1", "lab-a", "580.95", "[]", At) { Samples = samples };

    private static JobLogs Logs(params LogChunk[] chunks) => new("t-orderer", Message.Order, chunks);

    private (JsonObject Action, JsonObject Document)[] Added() =>
        _elastic.Bodies[^1].Split('\n', StringSplitOptions.RemoveEmptyEntries).Chunk(2)
            .Select(pair => (JsonNode.Parse(pair[0])!.AsObject(), JsonNode.Parse(pair[1])!.AsObject())).ToArray();

    [Test]
    public async Task The_history_is_a_stream_kept_fourteen_days_with_no_replica_its_policy_and_template_put_once()
    {
        await _readings.AppendHistoryAsync(Reading(new DeviceSample("gpu-0", 92, 1, 2, 3, 4, 5)), CancellationToken.None);
        await _readings.AppendHistoryAsync(Reading(new DeviceSample("gpu-0", 92, 1, 2, 3, 4, 5)), CancellationToken.None);

        Assert.That(_elastic.Requests, Is.EqualTo(new[]
        {
            "PUT /_ilm/policy/windlet-readings-history-test", "PUT /_index_template/windlet-readings-history-test",
            "POST /windlet-readings-history-test/_bulk?require_data_stream=true", "POST /windlet-readings-history-test/_bulk?require_data_stream=true"
        }));
        var policy = JsonNode.Parse(_elastic.Bodies[0])!["policy"]!["phases"]!;
        Assert.That(policy["delete"]!["min_age"]!.GetValue<string>(), Is.EqualTo("14d"));
        Assert.That(policy["hot"]!["actions"]!["rollover"]!["max_age"]!.GetValue<string>(), Is.EqualTo("1d"));
        var template = JsonNode.Parse(_elastic.Bodies[1])!.AsObject();
        Assert.Multiple(() =>
        {
            Assert.That(template["index_patterns"]!.AsArray().Select(p => p!.GetValue<string>()), Is.EqualTo(new[] { "windlet-readings-history-test" }), "this stream alone");
            Assert.That(template.ContainsKey("data_stream"));
            Assert.That(template["template"]!["settings"]!["number_of_replicas"]!.GetValue<int>(), Is.Zero, "green on one node");
            Assert.That(template["template"]!["settings"]!["index.lifecycle.name"]!.GetValue<string>(), Is.EqualTo("windlet-readings-history-test"));
            var mapping = template["template"]!["mappings"]!["properties"]!;
            Assert.That(mapping["@timestamp"]!["type"]!.GetValue<string>(), Is.EqualTo("date"));
            Assert.That((mapping["nodeId"]!["type"]!.GetValue<string>(), mapping["device"]!["type"]!.GetValue<string>()), Is.EqualTo(("keyword", "keyword")));
        });
    }

    [Test]
    public async Task Each_sample_is_added_under_its_node_device_and_time_in_the_fields_the_stats_read()
    {
        await _readings.AppendHistoryAsync(Reading(new DeviceSample("gpu-0", 92, 40_000_000_000L, 48_000_000_000L, 287.5, 61, 123456.75),
            new DeviceSample("MIG-1", null, 1, 10, null, null, null)), CancellationToken.None);

        var added = Added();
        Assert.That(added.Select(a => a.Action["create"]!["_id"]!.GetValue<string>()),
            Is.EqualTo(new[] { $"{Message.NodeId}:gpu-0:{At.Ticks}", $"{Message.NodeId}:MIG-1:{At.Ticks}" }), "only ever created, so the same reading is kept once");
        var doc = added[0].Document;
        Assert.Multiple(() =>
        {
            Assert.That(DateTime.Parse(doc["@timestamp"]!.GetValue<string>()).ToUniversalTime(), Is.EqualTo(At));
            Assert.That((doc["nodeId"]!.GetValue<string>(), doc["device"]!.GetValue<string>()), Is.EqualTo((Message.NodeId, "gpu-0")));
            Assert.That(doc["utilisationPct"]!.GetValue<double>(), Is.EqualTo(92));
            Assert.That((doc["memoryUsedBytes"]!.GetValue<long>(), doc["memoryTotalBytes"]!.GetValue<long>()), Is.EqualTo((40_000_000_000L, 48_000_000_000L)));
            Assert.That((doc["powerW"]!.GetValue<double>(), doc["temperatureC"]!.GetValue<double>(), doc["energyJ"]!.GetValue<double>()), Is.EqualTo((287.5, 61d, 123456.75)));
            Assert.That(added[1].Document["powerW"], Is.Null, "a MIG instance reads memory only");
        });
    }

    [Test]
    public async Task A_keys_use_is_a_stream_kept_ninety_days_under_its_account_its_key_and_when_in_the_fields_get_account_reads()
    {
        await _keyUses.KeepAsync(new KeyUse("t-1", "0123456789abcdef", At), CancellationToken.None);

        Assert.That(_elastic.Requests, Is.EqualTo(new[] { "PUT /_ilm/policy/windlet-key-uses-test", "PUT /_index_template/windlet-key-uses-test", "POST /windlet-key-uses-test/_bulk?require_data_stream=true" }));
        Assert.That(JsonNode.Parse(_elastic.Bodies[0])!["policy"]!["phases"]!["delete"]!["min_age"]!.GetValue<string>(), Is.EqualTo("90d"));
        var mapping = JsonNode.Parse(_elastic.Bodies[1])!["template"]!["mappings"]!["properties"]!;
        Assert.That((mapping["@timestamp"]!["type"]!.GetValue<string>(), mapping["tenantId"]!["type"]!.GetValue<string>(), mapping["keyId"]!["type"]!.GetValue<string>()), Is.EqualTo(("date", "keyword", "keyword")));

        var (action, document) = Added().Single();
        Assert.Multiple(() =>
        {
            Assert.That(action["create"]!["_id"]!.GetValue<string>(), Is.EqualTo($"t-1:0123456789abcdef:{At.Ticks}"), "one sent twice is kept once");
            Assert.That((document["tenantId"]!.GetValue<string>(), document["keyId"]!.GetValue<string>()), Is.EqualTo(("t-1", "0123456789abcdef")));
            Assert.That(DateTime.Parse(document["@timestamp"]!.GetValue<string>()).ToUniversalTime(), Is.EqualTo(At));
        });
    }

    [Test]
    public async Task The_logs_are_a_stream_kept_seven_days_one_document_per_chunk_under_order_and_seq()
    {
        await _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "hello\n", 0, false), new LogChunk(1, LogOutput.Err, At.AddSeconds(1), "", 512, true)), CancellationToken.None);

        Assert.That(_elastic.Requests, Is.EqualTo(new[] { "PUT /_ilm/policy/windlet-logs-test", "PUT /_index_template/windlet-logs-test", "POST /windlet-logs-test/_bulk?require_data_stream=true" }));
        Assert.That(JsonNode.Parse(_elastic.Bodies[0])!["policy"]!["phases"]!["delete"]!["min_age"]!.GetValue<string>(), Is.EqualTo("7d"));
        var mapping = JsonNode.Parse(_elastic.Bodies[1])!["template"]!["mappings"]!["properties"]!;
        Assert.That(mapping["text"]!["index"]!.GetValue<bool>(), Is.False, "stored, not searched");
        Assert.That((mapping["tenantId"]!["type"]!.GetValue<string>(), mapping["order"]!["type"]!.GetValue<string>(), mapping["seq"]!["type"]!.GetValue<string>()), Is.EqualTo(("keyword", "keyword", "long")));

        var added = Added();
        Assert.That(added.Select(a => a.Action["create"]!["_id"]!.GetValue<string>()), Is.EqualTo(new[] { $"{Message.Order}:0", $"{Message.Order}:1" }));
        var last = added[1].Document;
        Assert.Multiple(() =>
        {
            Assert.That((last["tenantId"]!.GetValue<string>(), last["order"]!.GetValue<string>(), last["seq"]!.GetValue<long>()), Is.EqualTo(("t-orderer", Message.Order, 1L)));
            Assert.That((last["stream"]!.GetValue<string>(), last["text"]!.GetValue<string>(), last["droppedBytes"]!.GetValue<long>(), last["last"]!.GetValue<bool>()), Is.EqualTo(("err", "", 512L, true)));
            Assert.That(DateTime.Parse(last["@timestamp"]!.GetValue<string>()).ToUniversalTime(), Is.EqualTo(At.AddSeconds(1)));
            Assert.That(added[0].Document["stream"]!.GetValue<string>(), Is.EqualTo("out"));
        });
    }

    [Test]
    public async Task The_training_lines_are_a_stream_of_their_own_kept_a_year_until_told_in_the_logs_fields()
    {
        await _logs.KeepTrainingAsync(Logs(new LogChunk(4, LogOutput.Out, At, "windlet-training/1 {\"step\": 1}\n", 0, true)), CancellationToken.None);

        Assert.That(_elastic.Requests, Is.EqualTo(new[] { "PUT /_ilm/policy/windlet-training-test", "PUT /_index_template/windlet-training-test", "POST /windlet-training-test/_bulk?require_data_stream=true" }));
        Assert.That(JsonNode.Parse(_elastic.Bodies[0])!["policy"]!["phases"]!["delete"]!["min_age"]!.GetValue<string>(), Is.EqualTo("365d"));
        var added = Added().Single();
        Assert.That(added.Action["create"]!["_id"]!.GetValue<string>(), Is.EqualTo($"{Message.Order}:4"));
        Assert.That((added.Document["order"]!.GetValue<string>(), added.Document["seq"]!.GetValue<long>(), added.Document["last"]!.GetValue<bool>()), Is.EqualTo((Message.Order, 4L, true)));
    }

    [Test]
    public async Task The_days_told_with_training_lines_move_the_streams_policy_once_and_stay_when_none_are_told()
    {
        var lines = Logs(new LogChunk(4, LogOutput.Out, At, "windlet-training/1 {\"step\": 1}\n", 0, false));
        await _logs.KeepTrainingAsync(lines with { TrainingDays = 30 }, CancellationToken.None);
        Assert.That(DaysPut(), Is.EqualTo(new[] { "30d" }), "told before the first write, the default is never put");
        await _logs.KeepTrainingAsync(lines with { TrainingDays = 30 }, CancellationToken.None);
        await _logs.KeepTrainingAsync(lines, CancellationToken.None);
        Assert.That(DaysPut(), Is.EqualTo(new[] { "30d" }), "the same days, or none, put nothing");
        await _logs.KeepTrainingAsync(lines with { TrainingDays = 400 }, CancellationToken.None);
        Assert.That(DaysPut(), Is.EqualTo(new[] { "30d", "400d" }));

        string[] DaysPut() => _elastic.Requests.Zip(_elastic.Bodies).Where(r => r.First == "PUT /_ilm/policy/windlet-training-test")
            .Select(r => JsonNode.Parse(r.Second)!["policy"]!["phases"]!["delete"]!["min_age"]!.GetValue<string>()).ToArray();
    }

    [Test]
    public async Task A_chunk_already_there_is_kept_not_an_error()
    {
        _elastic.BulkAnswers[$"{Message.Order}:0"] = (409, "version_conflict_engine_exception");
        await _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "a", 0, false), new LogChunk(1, LogOutput.Out, At, "b", 0, false)), CancellationToken.None);
    }

    [Test]
    public void A_chunk_refused_for_itself_is_refused_and_one_the_store_cannot_take_now_is_unavailable()
    {
        _elastic.BulkAnswers[$"{Message.Order}:1"] = (400, "document_parsing_exception");
        Assert.That(async () => await _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "a", 0, false), new LogChunk(1, LogOutput.Out, At, "b", 0, false)), CancellationToken.None),
            Throws.InstanceOf<StoreRefusedException>().With.Message.Contains("document_parsing_exception"));

        _elastic.BulkAnswers[$"{Message.Order}:0"] = (429, "es_rejected_execution_exception");
        Assert.That(async () => await _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "a", 0, false), new LogChunk(1, LogOutput.Out, At, "b", 0, false)), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>(), "tried again, it lands: one refused beside it never drops it");
    }

    [Test]
    public void A_store_that_does_not_answer_is_unavailable_and_the_policy_and_template_are_put_again()
    {
        _elastic.PutAnswer = HttpStatusCode.ServiceUnavailable;
        Assert.That(async () => await _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "a", 0, false)), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>().With.Message.Contains("lifecycle policy"));
        _elastic.PutAnswer = HttpStatusCode.OK;
        _elastic.BulkAnswers[$"{Message.Order}:0"] = (503, "unavailable_shards_exception");
        Assert.That(async () => await _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "a", 0, false)), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>());
        _elastic.BulkAnswers.Clear();
        _elastic.Failing = true;
        Assert.That(async () => await _readings.AppendHistoryAsync(Reading(new DeviceSample("gpu-0", 1, 1, 1, 1, 1, 1)), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>());
        _elastic.Failing = false;
        _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "a", 0, false)), CancellationToken.None).GetAwaiter().GetResult();

        Assert.That(_elastic.Requests.Count(r => r == "PUT /_ilm/policy/windlet-logs-test"), Is.EqualTo(3), "put again after each that did not take");
    }

    [Test]
    public async Task A_whole_bulk_that_fails_puts_the_policy_and_template_again_since_the_store_may_come_back_without_them()
    {
        await _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "a", 0, false)), CancellationToken.None);
        _elastic.Failing = true;
        Assert.That(async () => await _logs.KeepAsync(Logs(new LogChunk(1, LogOutput.Out, At, "b", 0, false)), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>());
        _elastic.Failing = false;
        await _logs.KeepAsync(Logs(new LogChunk(1, LogOutput.Out, At, "b", 0, false)), CancellationToken.None);

        Assert.That(_elastic.Requests.Count(r => r == "PUT /_index_template/windlet-logs-test"), Is.EqualTo(2), "a wiped store would make a plain index of the next write, its fields text and kept for ever");
    }

    [Test]
    public async Task A_store_come_back_without_its_template_refuses_the_write_as_unavailable_and_the_next_puts_it_again()
    {
        await _logs.KeepAsync(Logs(new LogChunk(0, LogOutput.Out, At, "a", 0, false)), CancellationToken.None);
        Assert.That(_elastic.Requests[^1], Does.Contain("require_data_stream=true"), "never a plain index made of a write");

        _elastic.BulkAnswers[$"{Message.Order}:1"] = (404, "index_not_found_exception");
        Assert.That(async () => await _logs.KeepAsync(Logs(new LogChunk(1, LogOutput.Out, At, "b", 0, false)), CancellationToken.None),
            Throws.InstanceOf<StoreUnavailableException>(), "tried again, not dropped");
        _elastic.BulkAnswers.Clear();
        await _logs.KeepAsync(Logs(new LogChunk(1, LogOutput.Out, At, "b", 0, false)), CancellationToken.None);

        Assert.That(_elastic.Requests.Count(r => r == "PUT /_index_template/windlet-logs-test"), Is.EqualTo(2));
    }
}
