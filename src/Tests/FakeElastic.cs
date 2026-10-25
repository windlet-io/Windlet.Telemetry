using System.Net;
using System.Text;
using System.Text.Json.Nodes;

namespace Tests;

/// <summary>
/// Elasticsearch over HTTP, in memory: every request and body in order; an index looked up, made, written to; a lifecycle
/// policy and an index template put; a bulk of documents added, each created unless <see cref="BulkAnswers"/> says otherwise.
/// </summary>
internal sealed class FakeElastic : HttpMessageHandler
{
    public List<string> Requests { get; } = [];
    public List<string> Bodies { get; } = [];
    public bool Failing { get; set; }
    public bool IndexExists { get; set; }
    public bool RefuseWrites { get; set; }
    public bool BadDocument { get; set; }
    public bool ClosedIndex { get; set; }
    /// <summary>What the bulk answers for a document of this id, other than created: its status and error type.</summary>
    public Dictionary<string, (int Status, string? Type)> BulkAnswers { get; } = new(StringComparer.Ordinal);
    /// <summary>The status the policy and the template are put with.</summary>
    public HttpStatusCode PutAnswer { get; set; } = HttpStatusCode.OK;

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
        if (path.StartsWith("/_ilm/policy/") || path.StartsWith("/_index_template/"))
            return Answer(PutAnswer, new JsonObject { ["acknowledged"] = PutAnswer == HttpStatusCode.OK });
        if (path.EndsWith("/_bulk"))
            return Bulk(path.Split('/')[1], Bodies[^1]);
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

    private HttpResponseMessage Bulk(string index, string body)
    {
        var items = new JsonArray();
        var errors = false;
        var lines = body.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        for (var n = 0; n < lines.Length; n += 2)
        {
            var id = JsonNode.Parse(lines[n])!["create"]!["_id"]!.GetValue<string>();
            var item = new JsonObject { ["_index"] = index, ["_id"] = id };
            if (BulkAnswers.TryGetValue(id, out var answer))
            {
                errors = true;
                item["status"] = answer.Status;
                item["error"] = new JsonObject { ["type"] = answer.Type, ["reason"] = $"{answer.Type} for {id}" };
            }
            else
            {
                item["status"] = 201;
                item["result"] = "created";
            }
            items.Add(new JsonObject { ["create"] = item });
        }
        return Answer(HttpStatusCode.OK, new JsonObject { ["took"] = 1, ["errors"] = errors, ["items"] = items });
    }

    private static HttpResponseMessage Answer(HttpStatusCode status, JsonObject body)
    {
        var response = new HttpResponseMessage(status) { Content = new StringContent(body.ToJsonString(), Encoding.UTF8, "application/json") };
        response.Headers.Add("X-Elastic-Product", "Elasticsearch");
        return response;
    }
}
