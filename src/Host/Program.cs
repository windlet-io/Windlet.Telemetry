using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Windlet.Telemetry.Host;

internal static class Program
{
    private static async Task Main(string[] args)
    {
        Console.Title = "Windlet.Telemetry";
        var settings = BuildConfig().Get<Settings>() ?? new Settings();
        if (settings.Problems() is { Count: > 0 } problems)
            throw new InvalidOperationException("Windlet.Telemetry cannot start: " + string.Join("; ", problems) + ".");

        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder(args);
        builder.Logging.ClearProviders();
        builder.Logging.AddSimpleConsole(options =>
        {
            options.SingleLine = true;
            options.TimestampFormat = "yyyy-MM-dd HH:mm:ss ";
        });
        builder.Logging.AddShippedLogs();
        builder.Logging.AddFilter("Microsoft.*", LogLevel.Error);
        builder.Logging.AddFilter("System.Net.Http.*", LogLevel.Error);

        builder.Services.AddSingleton(settings);
        builder.Services.AddSingleton(TimeProvider.System);
        builder.Services.AddSingleton<ITelemetryStore, ElasticTelemetryStore>();
        builder.Services.AddSingleton<ReadingsKeeper>();
        builder.Services.AddSingleton<RabbitMqReadings>();
        builder.Services.AddSingleton<IReadingsBacklog>(sp => sp.GetRequiredService<RabbitMqReadings>());
        builder.Services.AddSingleton(sp => new Pulse(sp.GetRequiredService<ITelemetryStore>(), sp.GetRequiredService<IReadingsBacklog>(),
            sp.GetRequiredService<ReadingsKeeper>(), sp.GetRequiredService<TimeProvider>(), settings.CaughtUpBacklog, sp.GetRequiredService<ILogger<Pulse>>()));
        builder.Services.AddSingleton<ILogsStore, ElasticLogsStore>();
        builder.Services.AddSingleton<LogsKeeper>();
        builder.Services.AddSingleton<IKeyUsesStore, ElasticKeyUsesStore>();
        builder.Services.AddSingleton<KeyUsesKeeper>();
        builder.Services.AddHostedService(sp => sp.GetRequiredService<RabbitMqReadings>());
        builder.Services.AddHostedService<RabbitMqLogs>();
        builder.Services.AddHostedService<RabbitMqKeyUses>();
        builder.Services.AddHostedService<PulseService>();

        using var host = builder.Build();
        await host.RunAsync();
    }

    /// <summary>appsettings.json, then appsettings.{environment}.json (Development ships the placeholders), then the environment, which wins.</summary>
    private static IConfigurationRoot BuildConfig()
    {
        var env = Environment.GetEnvironmentVariable("DOTNET_ENVIRONMENT") ?? Environment.GetEnvironmentVariable("ASPNETCORE_ENVIRONMENT") ?? "Development";
        return new ConfigurationBuilder()
            .SetBasePath(AppContext.BaseDirectory)
            .AddJsonFile("appsettings.json", optional: true, reloadOnChange: false)
            .AddJsonFile($"appsettings.{env}.json", optional: true, reloadOnChange: false)
            .AddEnvironmentVariables()
            .Build();
    }
}
