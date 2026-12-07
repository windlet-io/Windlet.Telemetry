namespace Windlet.Telemetry;

/// <summary>
/// A node's latest readings as the edge took them: who it is, its driver and devices verbatim, when, the host memory its jobs
/// share (null when it said none), the build of the node that sent them (null when it said none), its link (Windlet.Ui#64: the bytes a second it downloaded at its last speed test,
/// when that ended, and its network interface's nominal megabits a second; each null when it said none), the free disk under its
/// data directory (Windlet.Ui#82) and the largest image it pulls (Windlet.Ui#62), each null when it said none, whether it is draining to
/// upgrade itself (Windlet.Ui#34: no order is placed on it), the node's contract as the edge read it and the last build its installer
/// put back (Windlet.Ui#34; each null when it said none), what the node said of its settings (Windlet.Ui#154: the values it runs on, what is pinned or refused, verbatim; null when it said none), and each device's sample for the history.
/// </summary>
public sealed record NodeReadings(string NodeId, string TenantId, string Node, string? Driver, string DevicesJson, DateTime ReceivedAt, long? HostMemoryBytes = null, string? Build = null,
    long? DownloadBytesPerSecond = null, DateTime? DownloadMeasuredAt = null, long? LinkMbps = null, long? FreeDiskBytes = null,
    long? ImageBoundBytes = null, bool Draining = false, int? Contract = null, string? FailedBuild = null, bool JobNetwork = false, bool JobPort = false, bool JobLand = false, long? ImageRoomBytes = null, string? SettingsJson = null)
{
    public IReadOnlyList<DeviceSample> Samples { get; init; } = [];
}

/// <summary>
/// What one device said at one reading, as the history keeps it: each where the node could read it, else null (a MIG instance
/// reads memory only). The memory used is its total less its free; the energy a count since the driver loaded, so what a job
/// used is the difference across its run.
/// </summary>
public sealed record DeviceSample(string Device, double? UtilisationPct, long? MemoryUsedBytes, long? MemoryTotalBytes, double? PowerW, double? TemperatureC, double? EnergyJ);

/// <summary>That the telemetry is running, and whether it had read every reading by then (its queue drained, or nearly).</summary>
public sealed record TelemetryPulse(DateTime PulseAt, bool CaughtUp);

/// <summary>Where the readings are kept: one document per node, its latest, the history of each device, and the pulse. Elasticsearch in the host.</summary>
public interface ITelemetryStore
{
    /// <summary>
    /// Keeps the node's readings over its previous ones. Throws <see cref="StoreUnavailableException"/> when the store does not
    /// answer, <see cref="StoreRefusedException"/> when it answers that it will never take these readings.
    /// </summary>
    Task KeepAsync(NodeReadings readings, CancellationToken cancellationToken);

    /// <summary>
    /// Adds each device's sample of these readings to the history, kept for its days; a sample already there is not added again.
    /// Throws as <see cref="KeepAsync"/> does.
    /// </summary>
    Task AppendHistoryAsync(NodeReadings readings, CancellationToken cancellationToken);

    /// <summary>Writes the pulse over the previous one. Throws <see cref="StoreUnavailableException"/> when the store does not answer.</summary>
    Task PulseAsync(TelemetryPulse pulse, CancellationToken cancellationToken);
}

/// <summary>That an agent key was used, as the edge said at most once in its time: the account, the key's id, when.</summary>
public sealed record KeyUse(string TenantId, string KeyId, DateTime UsedAt);

/// <summary>Where keys' uses are kept. Throws as <see cref="ITelemetryStore"/> does.</summary>
public interface IKeyUsesStore
{
    Task KeepAsync(KeyUse use, CancellationToken cancellationToken);
}

/// <summary>Where a job writes to: its standard output or its standard error.</summary>
public enum LogOutput { Out, Err }

/// <summary>
/// One piece of what a job wrote, as its node sent it: numbered from 0 in its run, so one sent twice is kept once; when the node
/// read it; the bytes of the run the node dropped before it (past the run's bound, or while the platform was slow); and whether
/// it is the run's last.
/// </summary>
public sealed record LogChunk(long Seq, LogOutput Output, DateTime At, string Text, long DroppedBytes, bool Last);

/// <summary>
/// What one order's job wrote since the node last sent, stamped by the edge with the account that ordered it and, where it holds
/// training lines or the run's end, with the days the platform keeps training lines (its setting jobs.training_days); null when
/// the edge said none.
/// </summary>
public sealed record JobLogs(string TenantId, string Order, IReadOnlyList<LogChunk> Chunks, int? TrainingDays = null);

/// <summary>Where the jobs' logs are kept, each for its days. Elasticsearch in the host.</summary>
public interface ILogsStore
{
    /// <summary>
    /// Adds the chunks; one already there is not added again. Throws <see cref="StoreUnavailableException"/> when the store does
    /// not answer, <see cref="StoreRefusedException"/> when it answers that it will never take them.
    /// </summary>
    Task KeepAsync(JobLogs logs, CancellationToken cancellationToken);

    /// <summary>Adds the training chunks (<see cref="TrainingLines"/>), kept the days the logs say, what is already kept too, as <see cref="KeepAsync"/> does.</summary>
    Task KeepTrainingAsync(JobLogs training, CancellationToken cancellationToken);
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
