using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry;

/// <summary>
/// The telemetry's pulse: written on an interval, so a reader of the readings knows they are current. A node silent in the
/// readings is silent only while the pulse is fresh and caught up; a stale pulse (the telemetry or its store down) or one behind
/// (its queue backed up or unreadable, no consumer on it, or the last reading not kept) says nothing about any node. The
/// market's process manager reads it before it loses one.
/// </summary>
public sealed class Pulse(ITelemetryStore store, IReadingsBacklog backlog, ReadingsKeeper keeper, TimeProvider clock, long caughtUpBacklog, ILogger<Pulse> logger)
{
    /// <summary>The pulse written, or null when the store did not take it.</summary>
    public async Task<TelemetryPulse?> BeatAsync(CancellationToken cancellationToken)
    {
        var waiting = await backlog.CountAsync(cancellationToken);
        var keeping = keeper.Keeping;
        var pulse = new TelemetryPulse(clock.GetUtcNow().UtcDateTime, keeping && waiting is { } n && n <= caughtUpBacklog);
        if (!keeping)
            logger.LogWarning("The readings are behind: the last one was not kept");
        else if (!pulse.CaughtUp)
            logger.LogWarning("The readings queue is behind: {Waiting}", waiting is { } count ? $"{count} waiting" : "unreadable, or no consumer on it");
        try
        {
            await store.PulseAsync(pulse, cancellationToken);
            return pulse;
        }
        catch (StoreUnavailableException ex)
        {
            logger.LogError("The pulse could not be written: {Message}", ex.Message);
            return null;
        }
    }
}
