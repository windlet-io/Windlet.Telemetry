namespace Windlet.Telemetry;

/// <summary>
/// A node's latest readings as the edge took them: who it is, its driver and devices verbatim, when, and the host memory it gives
/// each job (null when it said none).
/// </summary>
public sealed record NodeReadings(string NodeId, string TenantId, string Node, string? Driver, string DevicesJson, DateTime ReceivedAt, long? HostMemoryBytes = null);

/// <summary>That the telemetry is running, and whether it had read every reading by then (its queue drained, or nearly).</summary>
public sealed record TelemetryPulse(DateTime PulseAt, bool CaughtUp);

/// <summary>Where the readings are kept: one document per node, its latest, and the pulse. Elasticsearch in the host.</summary>
public interface ITelemetryStore
{
    /// <summary>
    /// Keeps the node's readings over its previous ones. Throws <see cref="StoreUnavailableException"/> when the store does not
    /// answer, <see cref="StoreRefusedException"/> when it answers that it will never take these readings.
    /// </summary>
    Task KeepAsync(NodeReadings readings, CancellationToken cancellationToken);

    /// <summary>Writes the pulse over the previous one. Throws <see cref="StoreUnavailableException"/> when the store does not answer.</summary>
    Task PulseAsync(TelemetryPulse pulse, CancellationToken cancellationToken);
}

/// <summary>The readings not yet read, as the broker counts them. RabbitMQ in the host.</summary>
public interface IReadingsBacklog
{
    /// <summary>The readings waiting on the queue; null when the queue cannot be read.</summary>
    Task<long?> CountAsync(CancellationToken cancellationToken);
}

/// <summary>The store did not answer: the same write may land when tried again.</summary>
public sealed class StoreUnavailableException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>The store answered that it will not take this write (the document itself is wrong): tried again, it never lands.</summary>
public sealed class StoreRefusedException(string message) : Exception(message);
