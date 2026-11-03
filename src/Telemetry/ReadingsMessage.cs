using System.Globalization;
using System.Text.Json;

namespace Windlet.Telemetry;

/// <summary>
/// A message of the readings exchange, as Windlet.Api's report-readings publishes it:
/// <c>{ tenantId, nodeId, node, driver, devices, hostMemoryBytes?, build?, smallestSize?, smallestMemoryBytes?, downloadBytesPerSecond?,
/// downloadMeasuredAt?, linkMbps?, freeDiskBytes?, imageBoundBytes?, imageRoomBytes?, draining?, jobNetwork?, jobPort?, jobLand?, contract?, held?, failedBuild?, receivedAt }</c>, the devices best-peer's
/// get-hardware-state array, the host memory the node's jobs share when it said, the build of the node (the commit it was built from)
/// when it said, the smallest size it sells (a name the edge found on the menu, with its floor for market-pm, not kept here) when it said,
/// its link when it said (how fast it downloaded at its speed test and when, its interface's nominal speed), its free disk and
/// the largest image it pulls when it said, whether it is draining to upgrade itself (spec#134; false when it said none), the node's
/// contract as the edge read it and the last build its installer put back when it said (whether the edge holds it is market-pm's to
/// read, not kept here: the API holds it again from the contract). A message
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
            if (!Whole(root, "hostMemoryBytes", out var hostMemoryBytes)) { why = "hostMemoryBytes is not a whole number of bytes, zero or more"; return false; }
            if (!Whole(root, "downloadBytesPerSecond", out var downloadBytesPerSecond)) { why = "downloadBytesPerSecond is not a whole number of bytes, zero or more"; return false; }
            if (!Whole(root, "linkMbps", out var linkMbps)) { why = "linkMbps is not a whole number of megabits, zero or more"; return false; }
            if (!Whole(root, "freeDiskBytes", out var freeDiskBytes)) { why = "freeDiskBytes is not a whole number of bytes, zero or more"; return false; }
            if (!Whole(root, "imageBoundBytes", out var imageBoundBytes)) { why = "imageBoundBytes is not a whole number of bytes, zero or more"; return false; }
            if (!Whole(root, "imageRoomBytes", out var imageRoomBytes)) { why = "imageRoomBytes is not a whole number of bytes, zero or more"; return false; }
            DateTime? downloadMeasuredAt = null;
            if (root.TryGetProperty("downloadMeasuredAt", out var measured) && measured.ValueKind != JsonValueKind.Null)
            {
                if (measured.ValueKind != JsonValueKind.String
                    || !DateTime.TryParse(measured.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var measuredAt))
                { why = "downloadMeasuredAt is not a date"; return false; }
                downloadMeasuredAt = measuredAt;
            }
            if (root.TryGetProperty("build", out var build) && build.ValueKind is not (JsonValueKind.Null or JsonValueKind.String))
            { why = "build is not a string"; return false; }
            var jobNetwork = false;
            if (root.TryGetProperty("jobNetwork", out var offers) && offers.ValueKind != JsonValueKind.Null)
            {
                if (offers.ValueKind is not (JsonValueKind.True or JsonValueKind.False)) { why = "jobNetwork is not true or false"; return false; }
                jobNetwork = offers.GetBoolean();
            }
            var jobPort = false;
            if (root.TryGetProperty("jobPort", out var ports) && ports.ValueKind != JsonValueKind.Null)
            {
                if (ports.ValueKind is not (JsonValueKind.True or JsonValueKind.False)) { why = "jobPort is not true or false"; return false; }
                jobPort = ports.GetBoolean();
            }
            var jobLand = false;
            if (root.TryGetProperty("jobLand", out var lands) && lands.ValueKind != JsonValueKind.Null)
            {
                if (lands.ValueKind is not (JsonValueKind.True or JsonValueKind.False)) { why = "jobLand is not true or false"; return false; }
                jobLand = lands.GetBoolean();
            }
            var draining = false;
            if (root.TryGetProperty("draining", out var drains) && drains.ValueKind != JsonValueKind.Null)
            {
                if (drains.ValueKind is not (JsonValueKind.True or JsonValueKind.False)) { why = "draining is not true or false"; return false; }
                draining = drains.GetBoolean();
            }
            if (!Whole(root, "contract", out var contract) || contract > int.MaxValue) { why = "contract is not a whole number, zero or more"; return false; }
            if (root.TryGetProperty("failedBuild", out var failed) && failed.ValueKind is not (JsonValueKind.Null or JsonValueKind.String))
            { why = "failedBuild is not a string"; return false; }
            if (root.TryGetProperty("smallestSize", out var smallest) && smallest.ValueKind is not (JsonValueKind.Null or JsonValueKind.String))
            { why = "smallestSize is not a string"; return false; }
            readings = new NodeReadings(nodeId, tenantId, node, Text(root, "driver"), devices.GetRawText(), receivedAt, hostMemoryBytes, Text(root, "build"), Text(root, "smallestSize"),
                downloadBytesPerSecond, downloadMeasuredAt, linkMbps, freeDiskBytes, imageBoundBytes, draining, (int?)contract, Text(root, "failedBuild"), jobNetwork, jobPort, jobLand, imageRoomBytes)
            {
                Samples = Samples(devices)
            };
            why = null;
            return true;
        }
    }

    /// <summary>A whole number, zero or more, when the field is there and not null; false when it is there and not one.</summary>
    private static bool Whole(JsonElement root, string name, out long? value)
    {
        value = null;
        if (!root.TryGetProperty(name, out var field) || field.ValueKind == JsonValueKind.Null) return true;
        if (field.ValueKind != JsonValueKind.Number || !field.TryGetInt64(out var whole) || whole < 0) return false;
        value = whole;
        return true;
    }

    /// <summary>
    /// Each device's sample, from the fields of best-peer's device: <c>utilisation_pct</c>, <c>memory.total_bytes</c> less
    /// <c>memory.free_bytes</c>, <c>power_w</c>, <c>temperature_c</c>, <c>energy_j</c>. A field missing or not a number is null;
    /// a device with no id has no history.
    /// </summary>
    private static List<DeviceSample> Samples(JsonElement devices)
    {
        var samples = new List<DeviceSample>();
        foreach (var device in devices.EnumerateArray())
        {
            if (device.ValueKind != JsonValueKind.Object || Text(device, "id") is not { } id) continue;
            long? total = null, used = null;
            if (device.TryGetProperty("memory", out var memory) && memory.ValueKind == JsonValueKind.Object)
            {
                total = Bytes(memory, "total_bytes");
                if (total is { } t && Bytes(memory, "free_bytes") is { } free && free <= t) used = t - free;
            }
            samples.Add(new DeviceSample(id, Number(device, "utilisation_pct"), used, total, Number(device, "power_w"), Number(device, "temperature_c"), Number(device, "energy_j")));
        }
        return samples;
    }

    private static double? Number(JsonElement o, string name) =>
        o.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;

    private static long? Bytes(JsonElement o, string name) =>
        o.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out var n) && n >= 0 ? n : null;

    private static string? Text(JsonElement o, string name) =>
        o.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(v.GetString()) ? v.GetString() : null;
}
