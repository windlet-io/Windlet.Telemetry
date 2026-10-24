using System.Globalization;
using System.Text.Json;

namespace Windlet.Telemetry;

/// <summary>
/// A message of the readings exchange, as Windlet.Api's report-readings publishes it:
/// <c>{ tenantId, nodeId, node, driver, devices, receivedAt }</c>, the devices best-peer's get-hardware-state array. A message
/// that is not that shape can never be kept, whatever is tried again.
/// </summary>
public static class ReadingsMessage
{
    public static bool TryRead(ReadOnlySpan<byte> body, out NodeReadings? readings, out string? why)
    {
        readings = null;
        JsonDocument doc;
        try { doc = JsonDocument.Parse(body.ToArray()); }
        catch (JsonException) { why = "the body is not JSON"; return false; }
        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) { why = "the body is not a JSON object"; return false; }
            if (Text(root, "nodeId") is not { } nodeId || !Guid.TryParse(nodeId, out _)) { why = "nodeId is missing or not a uuid"; return false; }
            if (Text(root, "tenantId") is not { } tenantId) { why = "tenantId is missing"; return false; }
            if (Text(root, "node") is not { } node) { why = "node is missing"; return false; }
            if (!root.TryGetProperty("devices", out var devices) || devices.ValueKind != JsonValueKind.Array) { why = "devices is missing or not an array"; return false; }
            if (Text(root, "receivedAt") is not { } at
                || !DateTime.TryParse(at, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var receivedAt))
            { why = "receivedAt is missing or not a date"; return false; }
            readings = new NodeReadings(nodeId, tenantId, node, Text(root, "driver"), devices.GetRawText(), receivedAt);
            why = null;
            return true;
        }
    }

    private static string? Text(JsonElement o, string name) =>
        o.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(v.GetString()) ? v.GetString() : null;
}
