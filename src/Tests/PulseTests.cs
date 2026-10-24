using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Windlet.Telemetry;

namespace Tests;

/// <summary>
/// The pulse: when the telemetry last said it was running, and whether its queue was drained (or nearly) by then. A queue behind
/// or unreadable (no consumer on it) is not caught up, nor is a pulse whose last reading was not kept, however short the queue;
/// a store that does not take the pulse leaves the last one to go stale.
/// </summary>
public class PulseTests
{
    private static readonly DateTimeOffset Now = new(2026, 10, 24, 8, 0, 0, TimeSpan.Zero);
    private FakeStore _store = null!;
    private FakeBacklog _backlog = null!;
    private ListLogger<Pulse> _log = null!;
    private ReadingsKeeper _keeper = null!;
    private Pulse _pulse = null!;

    [SetUp]
    public void SetUp()
    {
        _store = new FakeStore();
        _backlog = new FakeBacklog();
        _log = new ListLogger<Pulse>();
        _keeper = new ReadingsKeeper(_store, new ListLogger<ReadingsKeeper>()) { RetryDelays = [TimeSpan.FromMilliseconds(1)] };
        _pulse = new Pulse(_store, _backlog, _keeper, new FakeTimeProvider(Now), caughtUpBacklog: 100, _log);
    }

    [TestCase(0L, true)]
    [TestCase(100L, true)]
    [TestCase(101L, false)]
    [TestCase(null, false)]
    public async Task The_pulse_is_caught_up_only_while_the_queue_is_drained_or_nearly(long? waiting, bool caughtUp)
    {
        _backlog.Waiting = waiting;
        Assert.That(await _pulse.BeatAsync(CancellationToken.None), Is.EqualTo(new TelemetryPulse(Now.UtcDateTime, caughtUp)));
        Assert.That(_store.Pulses.Single(), Is.EqualTo(new TelemetryPulse(Now.UtcDateTime, caughtUp)));
        Assert.That(_log.Lines.Any(l => l.Level == LogLevel.Warning), Is.EqualTo(!caughtUp), "a pulse behind says why");
    }

    [Test]
    public async Task A_pulse_whose_last_reading_was_not_kept_is_behind_with_the_queue_empty_until_one_is()
    {
        _backlog.Waiting = 0;
        _store.Refusing = true;
        await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None);
        Assert.That((await _pulse.BeatAsync(CancellationToken.None))!.CaughtUp, Is.False, "every reading refused: no node's silence means anything");
        await _keeper.HandleAsync(Message.Body(new System.Text.Json.Nodes.JsonObject { ["nodeId"] = "x" }), CancellationToken.None);
        Assert.That((await _pulse.BeatAsync(CancellationToken.None))!.CaughtUp, Is.False, "every message dropped as no reading: the same");

        _store.Refusing = false;
        await _keeper.HandleAsync(Message.Body(Message.Reading()), CancellationToken.None);
        Assert.That((await _pulse.BeatAsync(CancellationToken.None))!.CaughtUp, Is.True);
        Assert.That(_log.Lines.Count(l => l.Level == LogLevel.Warning && l.Message.Contains("not kept")), Is.EqualTo(2));
    }

    [Test]
    public async Task A_pulse_beaten_while_a_reading_is_being_tried_again_is_behind()
    {
        _backlog.Waiting = 0;
        var readings = new FakeStore { Down = int.MaxValue };
        var keeper = new ReadingsKeeper(readings, new ListLogger<ReadingsKeeper>()) { RetryDelays = [TimeSpan.FromMilliseconds(1)] };
        var pulse = new Pulse(_store, _backlog, keeper, new FakeTimeProvider(Now), caughtUpBacklog: 100, _log);
        using var stopping = new CancellationTokenSource();
        var trying = keeper.HandleAsync(Message.Body(Message.Reading()), stopping.Token);
        while (readings.Writes == 0) await Task.Delay(1);
        Assert.That((await pulse.BeatAsync(CancellationToken.None))!.CaughtUp, Is.False, "the consumer is held on it: nothing behind it is kept");
        await stopping.CancelAsync();
        Assert.That(async () => await trying, Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task A_store_that_does_not_take_the_pulse_leaves_the_last_one_to_go_stale()
    {
        _backlog.Waiting = 0;
        _store.Down = 1;
        Assert.That(await _pulse.BeatAsync(CancellationToken.None), Is.Null);
        Assert.That(_store.Pulses, Is.Empty);
        Assert.That(_log.Lines.Single().Level, Is.EqualTo(LogLevel.Error));
    }
}
