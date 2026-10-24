using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry;

/// <summary>
/// One message of the readings queue into the store. A message that is not a reading, or one the store refuses, is dropped with
/// its reason: it can never be kept. A store that does not answer is tried again after each of <see cref="RetryDelays"/>, then
/// every last delay, until the reading lands or the service stops; the consumer waits on it, so no later reading of the node
/// overtakes it, and the queue itself is bounded (drop-head), so a long outage loses the oldest readings, never the newest.
/// <see cref="Keeping"/> says whether the last attempt kept its reading, for the <see cref="Pulse"/>.
/// </summary>
public sealed class ReadingsKeeper(ITelemetryStore store, ILogger<ReadingsKeeper> logger)
{
    public static readonly TimeSpan[] DefaultRetryDelays = [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(10)];

    private volatile bool _keeping = true;

    public IReadOnlyList<TimeSpan> RetryDelays { get; init; } = DefaultRetryDelays;

    /// <summary>
    /// False from a message dropped or a write that failed until the next reading is kept: while every reading is refused, or
    /// one is being tried again, the readings are not current, however short the queue.
    /// </summary>
    public bool Keeping => _keeping;

    /// <summary>True when the reading was kept, false when the message was dropped. Throws when the service stops before it lands.</summary>
    public async Task<bool> HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (!ReadingsMessage.TryRead(body.Span, out var readings, out var why))
        {
            _keeping = false;
            logger.LogWarning("A message on the readings queue was dropped: {Why}", why);
            return false;
        }
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await store.KeepAsync(readings!, cancellationToken);
                _keeping = true;
                return true;
            }
            catch (StoreRefusedException ex)
            {
                _keeping = false;
                logger.LogWarning("Node {Node}'s readings were dropped: the store refused them ({Message})", readings!.NodeId, ex.Message);
                return false;
            }
            catch (StoreUnavailableException ex)
            {
                _keeping = false;
                var delay = RetryDelays[Math.Min(attempt, RetryDelays.Count - 1)];
                logger.LogError("Node {Node}'s readings could not be kept: {Message}. Trying again in {Delay}.", readings!.NodeId, ex.Message, delay);
                await Task.Delay(delay, cancellationToken);
            }
        }
    }
}
