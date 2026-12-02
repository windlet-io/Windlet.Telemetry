using System.Text;
using Microsoft.Extensions.Logging;
using Windlet.Telemetry;

namespace Tests;

/// <summary>
/// One order's logs from the queue into the store: each chunk with its number, output, time, text, the bytes dropped before it
/// and whether it is the last, under the account that ordered the job; a chunk sent twice kept once; a message that is no job's
/// logs dropped with its reason; a store that does not answer tried again until the logs land or the service stops.
/// </summary>
public class LogsKeeperTests
{
    private FakeLogsStore _store = null!;
    private ListLogger<LogsKeeper> _log = null!;
    private LogsKeeper _keeper = null!;

    [SetUp]
    public void SetUp()
    {
        _store = new FakeLogsStore();
        _log = new ListLogger<LogsKeeper>();
        _keeper = new LogsKeeper(_store, _log) { RetryDelays = [TimeSpan.FromMilliseconds(1)] };
    }

    [Test]
    public async Task An_orders_chunks_are_kept_with_all_they_say_under_the_account_that_ordered_it()
    {
        var logs = Message.Logs(Message.Chunk(0, "GPU 0: NVIDIA RTX A6000\n"), Message.Chunk(1, "warning: low memory\n", "err", droppedBytes: 512, last: true));
        Assert.That(await _keeper.HandleAsync(Message.Body(logs), CancellationToken.None), Is.True);

        var at = new DateTime(2026, 10, 25, 9, 0, 0, 500, DateTimeKind.Utc);
        Assert.That(_store.Chunks.Values, Is.EqualTo(new[]
        {
            new LogChunk(0, LogOutput.Out, at, "GPU 0: NVIDIA RTX A6000\n", 0, false),
            new LogChunk(1, LogOutput.Err, at, "warning: low memory\n", 512, true)
        }));
        Assert.That(_store.Chunks.Values.All(c => c.At.Kind == DateTimeKind.Utc));
        Assert.That(_store.Tenants, Is.EqualTo(new[] { "t-orderer" }));
    }

    [Test]
    public async Task A_chunk_sent_twice_is_kept_once()
    {
        await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(0, "a"), Message.Chunk(1, "b"))), CancellationToken.None);
        await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(1, "b"), Message.Chunk(2, "c"))), CancellationToken.None);
        Assert.That(_store.Chunks.Values.Select(c => c.Text), Is.EqualTo(new[] { "a", "b", "c" }));
    }

    [Test]
    public async Task Its_training_lines_are_kept_apart_each_chunk_with_only_its_whole_training_lines_and_its_dropped_bytes_and_the_last_chunk_as_it_ends()
    {
        var line = "windlet-training/1 {\"step\": 10, \"loss\": 0.5}";
        var logs = Message.Logs(
            Message.Chunk(0, "loading\n" + line + "\r\nstep 10 done\n"),
            Message.Chunk(1, "nothing to chart\n"),
            Message.Chunk(2, line + "\n", "err"),
            Message.Chunk(3, "windlet-training/1 " + new string('x', 4096) + "\n" + "windlet-training/1 {\"step\": 20"),
            Message.Chunk(4, "windlet-training/1 {\"step\": 30, \"loss\": 0.2}\n", droppedBytes: 64, last: true));
        Assert.That(await _keeper.HandleAsync(Message.Body(logs), CancellationToken.None), Is.True);

        Assert.That(_store.Training.Values.Select(c => (c.Seq, c.Text, c.DroppedBytes, c.Last)), Is.EqualTo(new[]
        {
            (0L, line + "\n", 0L, false),
            (4L, "windlet-training/1 {\"step\": 30, \"loss\": 0.2}\n", 64L, true)
        }), "another output, an overlong line and a line not yet ended are not training lines");
        Assert.That(_store.Chunks, Has.Count.EqualTo(5), "the logs are kept whole as before");
    }

    [Test]
    public async Task The_days_the_edge_tells_are_kept_by_with_its_training_lines()
    {
        var told = Message.Logs(Message.Chunk(0, "windlet-training/1 {\"step\": 1, \"loss\": 1}\n"));
        await _keeper.HandleAsync(Message.Body(told), CancellationToken.None);
        Assert.That(_store.TrainingDays, Is.Null, "an edge that tells none");
        told["trainingDays"] = 30;
        await _keeper.HandleAsync(Message.Body(told), CancellationToken.None);
        Assert.That(_store.TrainingDays, Is.EqualTo(30));
    }

    [Test]
    public async Task A_run_that_printed_no_training_keeps_only_its_last_chunk_there()
    {
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(0, "hello\n"))), CancellationToken.None), Is.True);
        Assert.That(_store.Training, Is.Empty);

        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(1, "bye\n", last: true))), CancellationToken.None), Is.True);
        Assert.That(_store.Training.Values.Single(), Is.EqualTo(new LogChunk(1, LogOutput.Out, new DateTime(2026, 10, 25, 9, 0, 0, 500, DateTimeKind.Utc), "", 0, true)));
    }

    [Test]
    public async Task A_training_stream_that_stays_down_drops_its_lines_and_never_holds_the_logs_behind_it()
    {
        _store.TrainingDown = 5;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(0, "windlet-training/1 {\"step\": 1, \"loss\": 1}\n"))), CancellationToken.None), Is.True);
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(1, "next\n"))), CancellationToken.None), Is.True);
        Assert.That(_store.Chunks, Has.Count.EqualTo(2), "the logs land, the next message too");
        Assert.That(_store.Training, Is.Empty);
        Assert.That(_store.TrainingDown, Is.EqualTo(4), "the training stream was tried once, never again");
        Assert.That(_store.Writes, Is.EqualTo(2), "the logs are not sent again for the training stream");
        Assert.That(_log.Lines.Select(l => l.Message), Has.Some.Contains("training lines were dropped"));
    }

    [Test]
    public async Task An_empty_last_chunk_says_the_run_ended_with_nothing_more_written()
    {
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(7, "", last: true))), CancellationToken.None), Is.True);
        Assert.That(_store.Chunks.Values.Single(), Is.EqualTo(new LogChunk(7, LogOutput.Out, new DateTime(2026, 10, 25, 9, 0, 0, 500, DateTimeKind.Utc), "", 0, true)));
    }

    [TestCase("not json", "not JSON")]
    [TestCase("[]", "not a JSON object")]
    [TestCase("""{"order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[{"seq":0,"stream":"out","at":"2026-10-25T09:00:00Z","text":"a"}]}""", "tenantId")]
    [TestCase("""{"tenantId":"t-1","order":"d47924e1","chunks":[{"seq":0,"stream":"out","at":"2026-10-25T09:00:00Z","text":"a"}]}""", "order")]
    [TestCase("""{"tenantId":"t-1","order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[]}""", "chunks")]
    [TestCase("""{"tenantId":"t-1","order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[{"seq":-1,"stream":"out","at":"2026-10-25T09:00:00Z","text":"a"}]}""", "chunk 0: seq")]
    [TestCase("""{"tenantId":"t-1","order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[{"seq":0,"stream":"out","at":"2026-10-25T09:00:00Z","text":"a"},{"seq":1,"stream":"stdin","at":"2026-10-25T09:00:00Z","text":"b"}]}""", "chunk 1: stream")]
    [TestCase("""{"tenantId":"t-1","order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[{"seq":0,"stream":"out","at":"soon","text":"a"}]}""", "at is")]
    [TestCase("""{"tenantId":"t-1","order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[{"seq":0,"stream":"out","at":"2026-10-25T09:00:00Z"}]}""", "text")]
    [TestCase("""{"tenantId":"t-1","order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[{"seq":0,"stream":"out","at":"2026-10-25T09:00:00Z","text":"a","droppedBytes":-5}]}""", "droppedBytes")]
    [TestCase("""{"tenantId":"t-1","order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[{"seq":0,"stream":"out","at":"2026-10-25T09:00:00Z","text":"a","last":"yes"}]}""", "last")]
    [TestCase("""{"tenantId":"t-1","order":"0b9e2c41-7d3a-4c8e-9f10-2a3b4c5d6e7f","chunks":[{"seq":0,"stream":"out","at":"2026-10-25T09:00:00Z","text":"a"}],"trainingDays":0}""", "trainingDays")]
    public async Task A_message_that_is_no_jobs_logs_is_dropped_with_its_reason_and_never_tried_again(string body, string why)
    {
        Assert.That(await _keeper.HandleAsync(Encoding.UTF8.GetBytes(body), CancellationToken.None), Is.False);
        Assert.That(_store.Writes, Is.Zero);
        var line = _log.Lines.Single();
        Assert.That(line.Level, Is.EqualTo(LogLevel.Warning));
        Assert.That(line.Message, Does.Contain(why));
    }

    [Test]
    public async Task A_store_that_does_not_answer_is_tried_again_until_the_logs_land()
    {
        _store.Down = 2;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(0, "a"))), CancellationToken.None), Is.True);
        Assert.That((_store.Writes, _store.Chunks.Count), Is.EqualTo((3, 1)));
        Assert.That(_log.Lines.Count(l => l.Level == LogLevel.Error), Is.EqualTo(2));
    }

    [Test]
    public async Task Logs_the_store_refuses_are_dropped_with_their_reason()
    {
        _store.Refusing = true;
        Assert.That(await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(0, "a"))), CancellationToken.None), Is.False);
        Assert.That(_store.Writes, Is.EqualTo(1));
        Assert.That(_log.Lines.Single().Message, Does.Contain("refused").And.Contain(Message.Order));
    }

    [Test]
    public void Logs_still_being_tried_when_the_service_stops_are_not_taken_as_handled()
    {
        _store.Down = int.MaxValue;
        using var stopping = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
        Assert.That(async () => await _keeper.HandleAsync(Message.Body(Message.Logs(Message.Chunk(0, "a"))), stopping.Token), Throws.InstanceOf<OperationCanceledException>(),
            "the consumer leaves them unacknowledged for the next start");
        Assert.That(_store.Chunks, Is.Empty);
    }
}
