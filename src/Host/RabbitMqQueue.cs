using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Windlet.Telemetry.Host;

/// <summary>
/// A queue of this service bound to a fan-out exchange of Windlet.Api's and bounded (drop-head): one message at a time into
/// <see cref="HandleAsync"/>, acknowledged once it is kept or dropped. A message still being tried when the host stops is left
/// unacknowledged, so the broker hands it to the next start. This loop alone reconnects (the client's own recovery is off): when
/// the consumer's channel or the counting one closes (the broker's acknowledgement timeout, a failed acknowledgement, a lost
/// connection), the message in hand is cancelled and awaited, so it never lands after a later one, and both are opened again;
/// while they are closed the backlog is unreadable. The backlog is counted on a channel of its own, so a failed count never
/// closes the consumer's.
/// </summary>
public abstract class RabbitMqQueue(Settings settings, ILogger logger) : BackgroundService
{
    private static readonly TimeSpan HandlerGrace = TimeSpan.FromSeconds(30);

    private readonly SemaphoreSlim _handling = new(1, 1);
    private IConnection? _connection;
    private IChannel? _channel;
    private IChannel? _counting;
    private CancellationTokenSource? _session;

    protected Settings Settings { get; } = settings;
    protected abstract string QueueName { get; }
    protected abstract string ExchangeName { get; }
    /// <summary>What a message is called in this service's log.</summary>
    protected abstract string What { get; }
    protected abstract Dictionary<string, object?> Arguments { get; }

    /// <summary>Whether this message is let go as soon as it arrives, neither kept nor dropped.</summary>
    protected virtual bool Skipped(BasicDeliverEventArgs delivery) => false;

    /// <summary>The message into the store, or dropped; throws when the host stops before it lands.</summary>
    protected abstract Task HandleAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConnectAsync(stoppingToken);
                logger.LogInformation("Listening to '{Queue}', bound to '{Exchange}'", QueueName, ExchangeName);
                while (_channel is { IsOpen: true } && _counting is { IsOpen: true })
                    await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
                logger.LogError("The {What} consumer's channel closed; opening it again", What);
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
        var factory = new ConnectionFactory { Uri = new Uri(Settings.BusLink), AutomaticRecoveryEnabled = false, ClientProvidedName = $"windlet-telemetry-{What}" };
        _connection = await factory.CreateConnectionAsync(stoppingToken);
        var channel = await _connection.CreateChannelAsync(cancellationToken: stoppingToken);
        _channel = channel;
        await channel.ExchangeDeclareAsync(ExchangeName, ExchangeType.Fanout, durable: true, cancellationToken: stoppingToken);
        await channel.QueueDeclareAsync(QueueName, durable: true, exclusive: false, autoDelete: false, arguments: Arguments, cancellationToken: stoppingToken);
        await channel.QueueBindAsync(QueueName, ExchangeName, string.Empty, cancellationToken: stoppingToken);
        await channel.BasicQosAsync(0, Settings.Prefetch, false, stoppingToken);
        _counting = await _connection.CreateChannelAsync(cancellationToken: stoppingToken);

        var token = session.Token;
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, delivery) =>
        {
            try
            {
                if (Skipped(delivery))
                {
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, token);
                    return;
                }
                await _handling.WaitAsync(token);
                try
                {
                    await HandleAsync(delivery.Body, token);
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, token);
                }
                finally { _handling.Release(); }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { }
            catch (Exception ex)
            {
                logger.LogError("A message of the {What} queue could not be acknowledged: {Message}", What, ex.GetBaseException().Message);
            }
        };
        await channel.BasicConsumeAsync(QueueName, autoAck: false, consumer, stoppingToken);
    }

    /// <summary>The messages waiting on the queue; null when the queue cannot be read.</summary>
    public async Task<long?> CountAsync(CancellationToken cancellationToken)
    {
        if (_channel is not { IsOpen: true } || _counting is not { IsOpen: true } counting) return null;
        try { return await counting.MessageCountAsync(QueueName, cancellationToken); }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning("The {What} queue could not be counted: {Message}", What, ex.GetBaseException().Message);
            return null;
        }
    }

    private async Task CloseAsync()
    {
        if (_session is { } session)
        {
            await session.CancelAsync();
            // The message in hand stops at its next wait; it is awaited, so it never lands after the next consumer's.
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
