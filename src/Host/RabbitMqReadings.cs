using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Windlet.Telemetry.Host;

/// <summary>
/// The readings queue (<see cref="Settings.QueueName"/>), bound to Windlet.Api's readings exchange and bounded (drop-head): one
/// reading at a time into the <see cref="ReadingsKeeper"/>, acknowledged once it is kept or dropped. A reading still being tried
/// when the host stops is left unacknowledged, so the broker hands it to the next start. This loop alone reconnects (the
/// client's own recovery is off): when the consumer's channel or the counting one closes (the broker's acknowledgement timeout,
/// a failed acknowledgement, a lost connection), the reading in hand is cancelled and awaited, so it never lands after a later
/// one, and both are opened again; while they are closed the backlog is unreadable, so the pulse is behind. The backlog is
/// counted on a channel of its own, so a failed count never closes the consumer's.
/// </summary>
public sealed class RabbitMqReadings(Settings settings, ReadingsKeeper keeper, ILogger<RabbitMqReadings> logger) : BackgroundService, IReadingsBacklog
{
    private static readonly TimeSpan HandlerGrace = TimeSpan.FromSeconds(30);

    private readonly SemaphoreSlim _handling = new(1, 1);
    private IConnection? _connection;
    private IChannel? _channel;
    private IChannel? _counting;
    private CancellationTokenSource? _session;

    /// <summary>The queue's arguments: bounded, the oldest dropped first.</summary>
    public static Dictionary<string, object?> QueueArguments(Settings settings) =>
        new() { ["x-max-length"] = settings.QueueMaxLength, ["x-overflow"] = "drop-head" };

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConnectAsync(stoppingToken);
                logger.LogInformation("Listening to '{Queue}', bound to '{Exchange}'", settings.QueueName, settings.ReadingsExchange);
                while (_channel is { IsOpen: true } && _counting is { IsOpen: true })
                    await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
                logger.LogError("The readings consumer's channel closed; opening it again");
                await CloseAsync();
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
            catch (Exception ex)
            {
                logger.LogError("RabbitMQ connection failed: {Message}. Will retry in 5 seconds.", ex.GetBaseException().Message);
                await CloseAsync();
                try { await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken); }
                catch (OperationCanceledException) { return; }
            }
        }
    }

    private async Task ConnectAsync(CancellationToken stoppingToken)
    {
        var session = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        _session = session;
        var factory = new ConnectionFactory { Uri = new Uri(settings.BusLink), AutomaticRecoveryEnabled = false, ClientProvidedName = "windlet-telemetry" };
        _connection = await factory.CreateConnectionAsync(stoppingToken);
        var channel = await _connection.CreateChannelAsync(cancellationToken: stoppingToken);
        _channel = channel;
        await channel.ExchangeDeclareAsync(settings.ReadingsExchange, ExchangeType.Fanout, durable: true, cancellationToken: stoppingToken);
        await channel.QueueDeclareAsync(settings.QueueName, durable: true, exclusive: false, autoDelete: false, arguments: QueueArguments(settings), cancellationToken: stoppingToken);
        await channel.QueueBindAsync(settings.QueueName, settings.ReadingsExchange, string.Empty, cancellationToken: stoppingToken);
        await channel.BasicQosAsync(0, settings.Prefetch, false, stoppingToken);
        _counting = await _connection.CreateChannelAsync(cancellationToken: stoppingToken);

        var token = session.Token;
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, delivery) =>
        {
            try
            {
                if (ReadingsMessage.IsPulse(delivery.BasicProperties.Type))
                {
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, token);
                    return;
                }
                await _handling.WaitAsync(token);
                try
                {
                    await keeper.HandleAsync(delivery.Body, token);
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, token);
                }
                finally { _handling.Release(); }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { }
            catch (Exception ex)
            {
                logger.LogError("A reading could not be acknowledged: {Message}", ex.GetBaseException().Message);
            }
        };
        await channel.BasicConsumeAsync(settings.QueueName, autoAck: false, consumer, stoppingToken);
    }

    public async Task<long?> CountAsync(CancellationToken cancellationToken)
    {
        if (_channel is not { IsOpen: true } || _counting is not { IsOpen: true } counting) return null;
        try { return await counting.MessageCountAsync(settings.QueueName, cancellationToken); }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning("The readings queue could not be counted: {Message}", ex.GetBaseException().Message);
            return null;
        }
    }

    private async Task CloseAsync()
    {
        if (_session is { } session)
        {
            await session.CancelAsync();
            // The reading in hand stops at its next wait; it is awaited, so it never lands after the next consumer's.
            if (await _handling.WaitAsync(HandlerGrace)) _handling.Release();
        }
        foreach (var disposable in new IAsyncDisposable?[] { _counting, _channel, _connection })
            if (disposable is not null)
                try { await disposable.DisposeAsync(); } catch { }
        _session?.Dispose();
        (_counting, _channel, _connection, _session) = (null, null, null, null);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        await CloseAsync();
    }
}
