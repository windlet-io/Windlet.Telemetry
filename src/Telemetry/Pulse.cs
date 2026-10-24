using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry;

/// <summary>
/// The telemetry's pulse: written on an interval, so a reader of the readings knows they are current. A node silent in the
/// readings is silent only while the pulse is fresh and caught up; a stale pulse (the telemetry or its store down) or one behind
/// says nothing about any node. Behind is: the queue backed up or unreadable (no consumer on it), a reading being tried again
/// (the consumer is held on it), or messages dropped since the last pulse with none kept (every reading refused, or none a
/// reading: the edge's wire and this one disagree). One node's readings dropped while others are kept is not behind: that node
/// reads silent, as one whose reports are refused is. The market's process manager reads the pulse before it loses a node.
/// </summary>
public sealed class Pulse(ITelemetryStore store, IReadingsBacklog backlog, ReadingsKeeper keeper, TimeProvider clock, long caughtUpBacklog, ILogger<Pulse> logger)
{
    /// <summary>The pulse written, or null when the store did not take it.</summary>
    public async Task<TelemetryPulse?> BeatAsync(CancellationToken cancellationToken)
    {
        var waiting = await backlog.CountAsync(cancellationToken);
        var (kept, dropped) = keeper.TakeTally();
        var held = keeper.Retrying;
        var dropping = dropped > 0 && kept == 0;
        var drained = waiting is { } n && n <= caughtUpBacklog;
        var pulse = new TelemetryPulse(clock.GetUtcNow().UtcDateTime, !held && !dropping && drained);
        if (held)
            logger.LogWarning("The readings are behind: one is being tried again");
        else if (dropping)
            logger.LogWarning("The readings are behind: {Dropped} dropped and none kept since the last pulse", dropped);
        else if (!drained)
            logger.LogWarning("The readings queue is behind: {Waiting}", waiting is { } count ? $"{count} waiting" : "unreadable, or no consumer on it");
        try
        {
            await store.PulseAsync(pulse, cancellationToken);
            return pulse;
        }
        catch (Exception ex) when (ex is StoreUnavailableException or StoreRefusedException)
        {
            logger.LogError("The pulse could not be written: {Message}", ex.Message);
            return null;
        }
    }
}
