using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry.Host;

/// <summary>
/// The key uses queue (<see cref="Settings.KeyUsesQueueName"/>), bound to Windlet.Api's key uses exchange and bounded by count
/// (drop-head), apart from the readings and the logs: one use at a time into the <see cref="KeyUsesKeeper"/>.
/// </summary>
public sealed class RabbitMqKeyUses(Settings settings, KeyUsesKeeper keeper, ILogger<RabbitMqKeyUses> logger) : RabbitMqQueue(settings, logger)
{
    /// <summary>The queue's arguments: bounded, the oldest dropped first.</summary>
    public static Dictionary<string, object?> QueueArguments(Settings settings) =>
        new() { ["x-max-length"] = settings.KeyUsesQueueMaxLength, ["x-overflow"] = "drop-head" };

    protected override string QueueName => Settings.KeyUsesQueueName;
    protected override string ExchangeName => Settings.KeyUsesExchange;
    protected override string What => "key uses";
    protected override Dictionary<string, object?> Arguments => QueueArguments(Settings);
    protected override Task HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken) => keeper.HandleAsync(body, cancellationToken);
}
