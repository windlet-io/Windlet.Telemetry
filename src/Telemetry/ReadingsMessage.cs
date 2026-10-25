using System.Globalization;
using System.Text.Json;

namespace Windlet.Telemetry;

/// <summary>
/// A message of the readings exchange, as Windlet.Api's report-readings publishes it:
/// <c>{ tenantId, nodeId, node, driver, devices, hostMemoryBytes?, receivedAt }</c>, the devices best-peer's get-hardware-state
/// array and the host memory the node gives each job when it said. A message
/// that is not that shape can never be kept, whatever is tried again. The edge's pulse travels on the same exchange, typed
/// <see cref="PulseType"/>: it is no reading, so it is let go without being counted as one dropped.
/// </summary>
public static class ReadingsMessage
{
    public const string PulseType = "EdgePulse";

    /// <summary>Whether a message of this type is the edge's pulse, not a reading.</summary>
    public static bool IsPulse(string? type) => string.Equals(type, PulseType, StringComparison.Ordinal);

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
            long? hostMemoryBytes = null;
            if (root.TryGetProperty("hostMemoryBytes", out var host) && host.ValueKind != JsonValueKind.Null)
            {
                if (host.ValueKind != JsonValueKind.Number || !host.TryGetInt64(out var bytes) || bytes < 0)
                { why = "hostMemoryBytes is not a whole number of bytes, zero or more"; return false; }
                hostMemoryBytes = bytes;
            }
            readings = new NodeReadings(nodeId, tenantId, node, Text(root, "driver"), devices.GetRawText(), receivedAt, hostMemoryBytes);
            why = null;
            return true;
        }
    }

    private static string? Text(JsonElement o, string name) =>
        o.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(v.GetString()) ? v.GetString() : null;
}
