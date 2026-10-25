using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry.Host;

/// <summary>
/// The logs queue (<see cref="Settings.LogsQueueName"/>), bound to Windlet.Api's logs exchange and bounded by bytes
/// (drop-head), apart from the readings so the jobs' output never holds a node's readings behind it: one order's logs at a time
/// into the <see cref="LogsKeeper"/>.
/// </summary>
public sealed class RabbitMqLogs(Settings settings, LogsKeeper keeper, ILogger<RabbitMqLogs> logger) : RabbitMqQueue(settings, logger)
{
    /// <summary>The queue's arguments: bounded by bytes, the oldest dropped first.</summary>
    public static Dictionary<string, object?> QueueArguments(Settings settings) =>
        new() { ["x-max-length-bytes"] = settings.LogsQueueMaxBytes, ["x-overflow"] = "drop-head" };

    protected override string QueueName => Settings.LogsQueueName;
    protected override string ExchangeName => Settings.LogsExchange;
    protected override string What => "logs";
    protected override Dictionary<string, object?> Arguments => QueueArguments(Settings);
    protected override Task HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken) => keeper.HandleAsync(body, cancellationToken);
}
