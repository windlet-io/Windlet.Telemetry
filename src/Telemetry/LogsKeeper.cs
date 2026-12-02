using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry;

/// <summary>
/// One message of the logs queue into the store. A message that is no job's logs, or one the store refuses, is dropped with its
/// reason: it can never be kept. A store that does not answer is tried again after each of <see cref="RetryDelays"/>, then every
/// last delay, until the logs land or the service stops; the consumer waits on it, so a job's later chunks never land before its
/// earlier ones, and the queue itself is bounded by bytes (drop-head), so a long outage loses the oldest logs, never the newest.
/// A chunk sent twice is kept once, by its number in its run. Its windlet-training/1 lines are kept again apart, for longer
/// (<see cref="TrainingLines"/>), once its logs are.
/// </summary>
public sealed class LogsKeeper(ILogsStore store, ILogger<LogsKeeper> logger)
{
    public IReadOnlyList<TimeSpan> RetryDelays { get; init; } = ReadingsKeeper.DefaultRetryDelays;

    /// <summary>True when the logs were kept, false when the message was dropped. Throws when the service stops before they land.</summary>
    public async Task<bool> HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (!LogsMessage.TryRead(body.Span, out var logs, out var why))
        {
            logger.LogWarning("A message on the logs queue was dropped: {Why}", why);
            return false;
        }
        var training = TrainingLines.Of(logs!);
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await store.KeepAsync(logs!, cancellationToken);
                if (training is not null) await store.KeepTrainingAsync(training, cancellationToken);
                return true;
            }
            catch (StoreRefusedException ex)
            {
                logger.LogWarning("Order {Order}'s logs were dropped: the store refused them ({Message})", logs!.Order, ex.Message);
                return false;
            }
            catch (StoreUnavailableException ex)
            {
                var delay = RetryDelays[Math.Min(attempt, RetryDelays.Count - 1)];
                logger.LogError("Order {Order}'s logs could not be kept: {Message}. Trying again in {Delay}.", logs!.Order, ex.Message, delay);
                await Task.Delay(delay, cancellationToken);
            }
        }
    }
}
