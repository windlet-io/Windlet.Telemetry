using System.Globalization;
using System.Text.Json;

namespace Windlet.Telemetry;

/// <summary>
/// A message of the key uses exchange, as Windlet.Api publishes it, at most one for a key in its <c>KeyUseSeconds</c>:
/// <c>{ tenantId, keyId, usedAt }</c>, the key's id a hash of its hash, so nothing here can open anything. A message that is not
/// that shape can never be kept, whatever is tried again.
/// </summary>
public static class KeyUseMessage
{
    public static bool TryRead(ReadOnlySpan<byte> body, out KeyUse? use, out string? why)
    {
        use = null;
        JsonDocument doc;
        try { doc = JsonDocument.Parse(body.ToArray()); }
        catch (JsonException) { why = "the body is not JSON"; return false; }
        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) { why = "the body is not a JSON object"; return false; }
            if (Text(root, "tenantId") is not { } tenantId) { why = "tenantId is missing"; return false; }
            if (Text(root, "keyId") is not { } keyId) { why = "keyId is missing"; return false; }
            if (Text(root, "usedAt") is not { } at
                || !DateTime.TryParse(at, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var usedAt))
            { why = "usedAt is missing or not a date"; return false; }
            use = new KeyUse(tenantId, keyId, usedAt);
            why = null;
            return true;
        }
    }

    private static string? Text(JsonElement root, string name) =>
        root.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String && value.GetString() is { Length: > 0 } text ? text : null;
}
