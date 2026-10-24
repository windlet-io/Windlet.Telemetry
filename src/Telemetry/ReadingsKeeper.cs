using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry;

/// <summary>
/// One message of the readings queue into the store. A message that is not a reading is dropped with its reason: it can never
/// be kept. A store that does not answer is tried again after each of <see cref="RetryDelays"/>, then every last delay, until the
/// reading lands or the service stops; the consumer waits on it, so no later reading of the node overtakes it, and the queue
/// itself is bounded (drop-head), so a long outage loses the oldest readings, never the newest.
/// </summary>
public sealed class ReadingsKeeper(ITelemetryStore store, ILogger<ReadingsKeeper> logger)
{
    public static readonly TimeSpan[] DefaultRetryDelays = [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(10)];

    public IReadOnlyList<TimeSpan> RetryDelays { get; init; } = DefaultRetryDelays;

    /// <summary>True when the reading was kept, false when the message was dropped. Throws when the service stops before it lands.</summary>
    public async Task<bool> HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (!ReadingsMessage.TryRead(body.Span, out var readings, out var why))
        {
            logger.LogWarning("A message on the readings queue was dropped: {Why}", why);
            return false;
        }
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await store.KeepAsync(readings!, cancellationToken);
                return true;
            }
            catch (StoreUnavailableException ex)
            {
                var delay = RetryDelays[Math.Min(attempt, RetryDelays.Count - 1)];
                logger.LogError("Node {Node}'s readings could not be kept: {Message}. Trying again in {Delay}.", readings!.NodeId, ex.Message, delay);
                await Task.Delay(delay, cancellationToken);
            }
        }
    }
}
