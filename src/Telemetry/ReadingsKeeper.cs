using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry;

/// <summary>
/// One message of the readings queue into the store: the node's latest, then each device's sample added to the history. A message that is not a reading, or one the store refuses, is dropped with
/// its reason: it can never be kept. A store that does not answer is tried again after each of <see cref="RetryDelays"/>, then
/// every last delay, until the reading lands or the service stops; the consumer waits on it, so no later reading of the node
/// overtakes it, and the queue itself is bounded (drop-head), so a long outage loses the oldest readings, never the newest.
/// What the <see cref="Pulse"/> reads: whether the reading in hand is being tried again (<see cref="Retrying"/>), and how many
/// were kept and dropped since it last asked (<see cref="TakeTally"/>).
/// </summary>
public sealed class ReadingsKeeper(ITelemetryStore store, ILogger<ReadingsKeeper> logger)
{
    public static readonly TimeSpan[] DefaultRetryDelays = [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(10)];

    private volatile bool _retrying;
    private int _kept;
    private int _dropped;

    public IReadOnlyList<TimeSpan> RetryDelays { get; init; } = DefaultRetryDelays;

    /// <summary>True while the reading in hand did not land and waits to be tried again: nothing behind it is kept meanwhile.</summary>
    public bool Retrying => _retrying;

    /// <summary>The readings kept and the messages dropped since the last call, which starts the count again.</summary>
    public (int Kept, int Dropped) TakeTally() => (Interlocked.Exchange(ref _kept, 0), Interlocked.Exchange(ref _dropped, 0));

    /// <summary>True when the reading was kept, false when the message was dropped. Throws when the service stops before it lands.</summary>
    public async Task<bool> HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (!ReadingsMessage.TryRead(body.Span, out var readings, out var why))
        {
            Interlocked.Increment(ref _dropped);
            logger.LogWarning("A message on the readings queue was dropped: {Why}", why);
            return false;
        }
        try
        {
            for (var attempt = 0; ; attempt++)
            {
                try
                {
                    await store.KeepAsync(readings!, cancellationToken);
                    Interlocked.Increment(ref _kept);
                    await AppendHistoryAsync(readings!, cancellationToken);
                    return true;
                }
                catch (StoreRefusedException ex)
                {
                    Interlocked.Increment(ref _dropped);
                    logger.LogWarning("Node {Node}'s readings were dropped: the store refused them ({Message})", readings!.NodeId, ex.Message);
                    return false;
                }
                catch (StoreUnavailableException ex)
                {
                    _retrying = true;
                    var delay = RetryDelays[Math.Min(attempt, RetryDelays.Count - 1)];
                    logger.LogError("Node {Node}'s readings could not be kept: {Message}. Trying again in {Delay}.", readings!.NodeId, ex.Message, delay);
                    await Task.Delay(delay, cancellationToken);
                }
            }
        }
        finally { _retrying = false; }
    }

    /// <summary>
    /// The history once, after the latest has landed: a sample it does not take is let go with its reason, never tried again, so
    /// the latest readings, which say whether a node is up, are never held behind the history.
    /// </summary>
    private async Task AppendHistoryAsync(NodeReadings readings, CancellationToken cancellationToken)
    {
        if (readings.Samples.Count == 0) return;
        try { await store.AppendHistoryAsync(readings, cancellationToken); }
        catch (Exception ex) when (ex is StoreUnavailableException or StoreRefusedException)
        {
            logger.LogWarning("Node {Node}'s readings at {At:O} were kept without their history: {Message}", readings.NodeId, readings.ReceivedAt, ex.Message);
        }
    }
}
