using Microsoft.Extensions.Hosting;

namespace Windlet.Telemetry.Host;

/// <summary>Beats the <see cref="Pulse"/> on start and every <see cref="Settings.PulseSeconds"/> after.</summary>
public sealed class PulseService(Pulse pulse, Settings settings) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(settings.PulseSeconds));
        try
        {
            do await pulse.BeatAsync(stoppingToken);
            while (await timer.WaitForNextTickAsync(stoppingToken));
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
    }
}
