using System.Globalization;
using System.Text.Json;

namespace Windlet.Telemetry;

/// <summary>
/// A message of the logs exchange, as Windlet.Api's report-logs publishes it, one per order:
/// <c>{ tenantId, order, chunks: [{ seq, stream, at, text, droppedBytes?, last? }], trainingDays? }</c>, the tenant the account that ordered
/// the job, <c>stream</c> <c>out</c> or <c>err</c>. A message that is not that shape can never be kept, whatever is tried again.
/// </summary>
public static class LogsMessage
{
    public static bool TryRead(ReadOnlySpan<byte> body, out JobLogs? logs, out string? why)
    {
        logs = null;
        JsonDocument doc;
        try { doc = JsonDocument.Parse(body.ToArray()); }
        catch (JsonException) { why = "the body is not JSON"; return false; }
        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) { why = "the body is not a JSON object"; return false; }
            if (Text(root, "tenantId") is not { } tenantId) { why = "tenantId is missing"; return false; }
            if (Text(root, "order") is not { } order || !Guid.TryParse(order, out _)) { why = "order is missing or not a uuid"; return false; }
            if (!root.TryGetProperty("chunks", out var chunks) || chunks.ValueKind != JsonValueKind.Array || chunks.GetArrayLength() == 0)
            { why = "chunks is missing, not an array or empty"; return false; }
            var read = new List<LogChunk>();
            foreach (var chunk in chunks.EnumerateArray())
            {
                if (!TryChunk(chunk, out var one, out var wrong)) { why = $"chunk {read.Count}: {wrong}"; return false; }
                read.Add(one!);
            }
            int? days = null;
            if (root.TryGetProperty("trainingDays", out var told) && told.ValueKind != JsonValueKind.Null)
            {
                if (told.ValueKind != JsonValueKind.Number || !told.TryGetInt32(out var kept) || kept < 1)
                { why = "trainingDays is not a whole number of days, one or more"; return false; }
                days = kept;
            }
            logs = new JobLogs(tenantId, order, read, days);
            why = null;
            return true;
        }
    }

    private static bool TryChunk(JsonElement chunk, out LogChunk? read, out string? why)
    {
        read = null;
        if (chunk.ValueKind != JsonValueKind.Object) { why = "not a JSON object"; return false; }
        if (!chunk.TryGetProperty("seq", out var seq) || seq.ValueKind != JsonValueKind.Number || !seq.TryGetInt64(out var n) || n < 0)
        { why = "seq is not a whole number, zero or more"; return false; }
        LogOutput output;
        switch (Text(chunk, "stream"))
        {
            case "out": output = LogOutput.Out; break;
            case "err": output = LogOutput.Err; break;
            default: why = "stream is neither out nor err"; return false;
        }
        if (Text(chunk, "at") is not { } at
            || !DateTime.TryParse(at, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var when))
        { why = "at is missing or not a date"; return false; }
        if (!chunk.TryGetProperty("text", out var text) || text.ValueKind != JsonValueKind.String) { why = "text is missing or not a string"; return false; }
        long dropped = 0;
        if (chunk.TryGetProperty("droppedBytes", out var d) && d.ValueKind != JsonValueKind.Null
            && (d.ValueKind != JsonValueKind.Number || !d.TryGetInt64(out dropped) || dropped < 0))
        { why = "droppedBytes is not a whole number of bytes, zero or more"; return false; }
        var last = false;
        if (chunk.TryGetProperty("last", out var l) && l.ValueKind != JsonValueKind.Null)
        {
            if (l.ValueKind is not (JsonValueKind.True or JsonValueKind.False)) { why = "last is not true or false"; return false; }
            last = l.GetBoolean();
        }
        read = new LogChunk(n, output, when, text.GetString()!, dropped, last);
        why = null;
        return true;
    }

    private static string? Text(JsonElement o, string name) =>
        o.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(v.GetString()) ? v.GetString() : null;
}
