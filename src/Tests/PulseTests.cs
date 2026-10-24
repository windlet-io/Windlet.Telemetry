using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Windlet.Telemetry;

namespace Tests;

/// <summary>
/// The pulse: when the telemetry last said it was running, and whether its queue was drained (or nearly) by then. A queue behind
/// or unreadable is not caught up; a store that does not take the pulse leaves the last one to go stale.
/// </summary>
public class PulseTests
{
    private static readonly DateTimeOffset Now = new(2026, 10, 24, 8, 0, 0, TimeSpan.Zero);
    private FakeStore _store = null!;
    private FakeBacklog _backlog = null!;
    private ListLogger<Pulse> _log = null!;
    private Pulse _pulse = null!;

    [SetUp]
    public void SetUp()
    {
        _store = new FakeStore();
        _backlog = new FakeBacklog();
        _log = new ListLogger<Pulse>();
        _pulse = new Pulse(_store, _backlog, new FakeTimeProvider(Now), caughtUpBacklog: 100, _log);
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
    public async Task A_store_that_does_not_take_the_pulse_leaves_the_last_one_to_go_stale()
    {
        _backlog.Waiting = 0;
        _store.Down = 1;
        Assert.That(await _pulse.BeatAsync(CancellationToken.None), Is.Null);
        Assert.That(_store.Pulses, Is.Empty);
        Assert.That(_log.Lines.Single().Level, Is.EqualTo(LogLevel.Error));
    }
}
