using System.Text;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;
using Windlet.Telemetry;

namespace Tests;

/// <summary>
/// The store in memory: the readings by node, the pulses in order; down while <see cref="Down"/> is above zero, one failed write
/// at a time; refusing every reading while <see cref="Refusing"/>. The history apart: its samples in order, down while
/// <see cref="HistoryDown"/>, refusing while <see cref="HistoryRefusing"/>.
/// </summary>
internal sealed class FakeStore : ITelemetryStore
{
    public Dictionary<string, NodeReadings> Readings { get; } = new(StringComparer.Ordinal);
    public List<TelemetryPulse> Pulses { get; } = [];
    public int Down { get; set; }
    public bool Refusing { get; set; }
    public int Writes { get; private set; }
    public List<(string NodeId, DateTime At, DeviceSample Sample)> History { get; } = [];
    public int HistoryWrites { get; private set; }
    public bool HistoryDown { get; set; }
    public bool HistoryRefusing { get; set; }

    public Task KeepAsync(NodeReadings readings, CancellationToken cancellationToken)
    {
        Fail();
        if (Refusing) throw new StoreRefusedException("mapper_parsing_exception");
        Readings[readings.NodeId] = readings;
        return Task.CompletedTask;
    }

    public Task AppendHistoryAsync(NodeReadings readings, CancellationToken cancellationToken)
    {
        HistoryWrites++;
        if (HistoryDown) throw new StoreUnavailableException("the history is down");
        if (HistoryRefusing) throw new StoreRefusedException("mapper_parsing_exception");
        History.AddRange(readings.Samples.Select(s => (readings.NodeId, readings.ReceivedAt, s)));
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

/// <summary>The logs in memory, by order and seq, a chunk sent twice kept once; down while <see cref="Down"/> is above zero.</summary>
internal sealed class FakeLogsStore : ILogsStore
{
    public SortedDictionary<string, LogChunk> Chunks { get; } = new(StringComparer.Ordinal);
    public List<string> Tenants { get; } = [];
    public int Down { get; set; }
    public bool Refusing { get; set; }
    public int Writes { get; private set; }

    public Task KeepAsync(JobLogs logs, CancellationToken cancellationToken)
    {
        Writes++;
        if (Down > 0) { Down--; throw new StoreUnavailableException("the store is down"); }
        if (Refusing) throw new StoreRefusedException("document_parsing_exception");
        foreach (var chunk in logs.Chunks) Chunks.TryAdd($"{logs.Order}:{chunk.Seq:D6}", chunk);
        Tenants.Add(logs.TenantId);
        return Task.CompletedTask;
    }

    public SortedDictionary<string, LogChunk> Training { get; } = new(StringComparer.Ordinal);
    public int TrainingDown { get; set; }
    public int? TrainingDays { get; private set; }

    public Task KeepTrainingAsync(JobLogs training, CancellationToken cancellationToken)
    {
        if (TrainingDown > 0) { TrainingDown--; throw new StoreUnavailableException("the training stream is down"); }
        TrainingDays = training.TrainingDays;
        foreach (var chunk in training.Chunks) Training.TryAdd($"{training.Order}:{chunk.Seq:D6}", chunk);
        return Task.CompletedTask;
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

    public const string Order = "0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f";

    /// <summary>One order's logs as Windlet.Api's report-logs publishes them to the logs exchange.</summary>
    public static JsonObject Logs(params JsonObject[] chunks) => new()
    {
        ["tenantId"] = "t-orderer",
        ["order"] = Order,
        ["chunks"] = new JsonArray(chunks.Select(JsonNode (c) => c).ToArray())
    };

    public static JsonObject Chunk(long seq, string text, string stream = "out", long? droppedBytes = null, bool? last = null)
    {
        var chunk = new JsonObject { ["seq"] = seq, ["stream"] = stream, ["at"] = "2026-10-25T09:00:00.5000000Z", ["text"] = text };
        if (droppedBytes is { } d) chunk["droppedBytes"] = d;
        if (last is { } l) chunk["last"] = l;
        return chunk;
    }

    public static byte[] Body(JsonNode message) => Encoding.UTF8.GetBytes(message.ToJsonString());
}
