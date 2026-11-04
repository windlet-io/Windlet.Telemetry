using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry;

/// <summary>
/// One message of the key uses queue into the store. A message that is no key's use, or one the store refuses, is dropped with its
/// reason: it can never be kept. A store that does not answer is tried again after each of <see cref="RetryDelays"/>, then every
/// last delay, until the use lands or the service stops; the queue itself is bounded (drop-head), so a long outage loses the oldest
/// uses, never the newest.
/// </summary>
public sealed class KeyUsesKeeper(IKeyUsesStore store, ILogger<KeyUsesKeeper> logger)
{
    public IReadOnlyList<TimeSpan> RetryDelays { get; init; } = ReadingsKeeper.DefaultRetryDelays;

    /// <summary>True when the use was kept, false when the message was dropped. Throws when the service stops before it lands.</summary>
    public async Task<bool> HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        if (!KeyUseMessage.TryRead(body.Span, out var use, out var why))
        {
            logger.LogWarning("A message on the key uses queue was dropped: {Why}", why);
            return false;
        }
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await store.KeepAsync(use!, cancellationToken);
                return true;
            }
            catch (StoreRefusedException ex)
            {
                logger.LogWarning("A key's use was dropped: the store refused it ({Message})", ex.Message);
                return false;
            }
            catch (StoreUnavailableException ex)
            {
                var delay = RetryDelays[Math.Min(attempt, RetryDelays.Count - 1)];
                logger.LogError("A key's use could not be kept: {Message}. Trying again in {Delay}.", ex.Message, delay);
                await Task.Delay(delay, cancellationToken);
            }
        }
    }
}
