namespace Windlet.Telemetry;

/// <summary>
/// The windlet-training/1 lines of a job's standard output (Windlet.Api's image contract), kept apart from its logs and longer, so
/// a run's training stands after its logs are let go. Each chunk keeps only its whole lines that start with <see cref="Prefix"/>
/// and are at most <see cref="LineMaxChars"/> long, under its own number and with the bytes the run dropped before it; the run's
/// last chunk is kept as it is, so a reader knows the run said all it will and how much of it was dropped. A line the node cut across two chunks is not kept: an image prints a training line in one write.
/// </summary>
public static class TrainingLines
{
    public const string Prefix = "windlet-training/1 ";
    public const int LineMaxChars = 4096;

    /// <summary>The training chunks of <paramref name="logs"/>, or null when it holds none.</summary>
    public static JobLogs? Of(JobLogs logs)
    {
        var kept = new List<LogChunk>();
        foreach (var chunk in logs.Chunks)
        {
            if (chunk.Last)
            {
                kept.Add(chunk with { Text = Lines(chunk) });
                continue;
            }
            var text = Lines(chunk);
            if (text.Length > 0) kept.Add(chunk with { Text = text });
        }
        return kept.Count == 0 ? null : logs with { Chunks = kept };
    }

    private static string Lines(LogChunk chunk)
    {
        if (chunk.Output != LogOutput.Out || !chunk.Text.Contains(Prefix, StringComparison.Ordinal)) return string.Empty;
        var lines = chunk.Text.Split('\n');
        return string.Concat(lines.Take(lines.Length - 1)
            .Select(l => l.EndsWith('\r') ? l[..^1] : l)
            .Where(l => l.StartsWith(Prefix, StringComparison.Ordinal) && l.Length <= LineMaxChars)
            .Select(l => l + "\n"));
    }
}
