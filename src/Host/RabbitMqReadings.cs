using Microsoft.Extensions.Logging;
using RabbitMQ.Client.Events;

namespace Windlet.Telemetry.Host;

/// <summary>
/// The readings queue (<see cref="Settings.QueueName"/>), bound to Windlet.Api's readings exchange and bounded by count
/// (drop-head): one reading at a time into the <see cref="ReadingsKeeper"/>. The edge's pulse on the exchange is acknowledged
/// and neither kept nor dropped. While the consumer is closed the backlog is unreadable, so the pulse is behind.
/// </summary>
public sealed class RabbitMqReadings(Settings settings, ReadingsKeeper keeper, ILogger<RabbitMqReadings> logger) : RabbitMqQueue(settings, logger), IReadingsBacklog
{
    /// <summary>The queue's arguments: bounded, the oldest dropped first.</summary>
    public static Dictionary<string, object?> QueueArguments(Settings settings) =>
        new() { ["x-max-length"] = settings.QueueMaxLength, ["x-overflow"] = "drop-head" };

    protected override string QueueName => Settings.QueueName;
    protected override string ExchangeName => Settings.ReadingsExchange;
    protected override string What => "readings";
    protected override Dictionary<string, object?> Arguments => QueueArguments(Settings);
    protected override bool Skipped(BasicDeliverEventArgs delivery) => ReadingsMessage.IsPulse(delivery.BasicProperties.Type);
    protected override Task HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken) => keeper.HandleAsync(body, cancellationToken);
}
