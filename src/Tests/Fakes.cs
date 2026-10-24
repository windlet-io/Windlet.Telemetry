using System.Text;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Windlet.Telemetry;

namespace Tests;

/// <summary>
/// The store in memory: the readings by node, the pulses in order; down while <see cref="Down"/> is above zero, one failed write
/// at a time; refusing every reading while <see cref="Refusing"/>.
/// </summary>
internal sealed class FakeStore : ITelemetryStore
{
    public Dictionary<string, NodeReadings> Readings { get; } = new(StringComparer.Ordinal);
    public List<TelemetryPulse> Pulses { get; } = [];
    public int Down { get; set; }
    public bool Refusing { get; set; }
    public int Writes { get; private set; }

    public Task KeepAsync(NodeReadings readings, CancellationToken cancellationToken)
    {
        Fail();
        if (Refusing) throw new StoreRefusedException("mapper_parsing_exception");
        Readings[readings.NodeId] = readings;
        return Task.CompletedTask;
    }

    public Task PulseAsync(TelemetryPulse pulse, CancellationToken cancellationToken)
    {
        Fail();
        Pulses.Add(pulse);
        return Task.CompletedTask;
    }

    private void Fail()
    {
        Writes++;
        if (Down > 0) { Down--; throw new StoreUnavailableException("the store is down"); }
    }
}

internal sealed class FakeBacklog : IReadingsBacklog
{
    public long? Waiting { get; set; }
    public Task<long?> CountAsync(CancellationToken cancellationToken) => Task.FromResult(Waiting);
}

internal sealed class ListLogger<T> : ILogger<T>
{
    public List<(LogLevel Level, string Message)> Lines { get; } = [];
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(LogLevel logLevel) => true;
    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
        Lines.Add((logLevel, formatter(state, exception)));
}

internal static class Message
{
    public const string NodeId = "6f1c2b9e-3a4d-4e5f-8a7b-1c2d3e4f5a6b";

    /// <summary>A reading as Windlet.Api's RabbitMqReadingsBus.Message publishes it.</summary>
    public static JsonObject Reading(string nodeId = NodeId, string receivedAt = "2026-10-24T08:00:00.0000000Z") => new()
    {
        ["tenantId"] = "t-1",
        ["nodeId"] = nodeId,
        ["node"] = "lab-a",
        ["driver"] = "580.95",
        ["devices"] = new JsonArray(new JsonObject { ["id"] = "gpu-0", ["name"] = "a device", ["availability"] = new JsonObject { ["state"] = "free" } }),
        ["receivedAt"] = receivedAt
    };

    public static byte[] Body(JsonNode message) => Encoding.UTF8.GetBytes(message.ToJsonString());
}
