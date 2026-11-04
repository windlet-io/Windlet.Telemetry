using System.Text;
using Microsoft.Extensions.Logging;
using Windlet.Telemetry;

namespace Tests;

/// <summary>
/// A key's use from the queue into the store: what it says, kept; a message that is none dropped with its reason; a store that
/// refuses it dropped; a store that does not answer tried again until it lands.
/// </summary>
public class KeyUsesKeeperTests
{
    private sealed class Store : IKeyUsesStore
    {
        public List<KeyUse> Kept { get; } = [];
        public int Down { get; set; }
        public bool Refusing { get; set; }

        public Task KeepAsync(KeyUse use, CancellationToken cancellationToken)
        {
            if (Down > 0) { Down--; throw new StoreUnavailableException("down"); }
            if (Refusing) throw new StoreRefusedException("mapper_parsing_exception");
            Kept.Add(use);
            return Task.CompletedTask;
        }
    }

    private Store _store = null!;
    private KeyUsesKeeper _keeper = null!;

    private static ReadOnlyMemory<byte> Body(string json) => Encoding.UTF8.GetBytes(json);
    private const string AUse = """{ "tenantId": "t-1", "keyId": "0123456789abcdef", "usedAt": "2026-11-04T01:00:00.0000000Z" }""";

    [SetUp]
    public void SetUp()
    {
        _store = new Store();
        _keeper = new KeyUsesKeeper(_store, new ListLogger<KeyUsesKeeper>()) { RetryDelays = [TimeSpan.FromMilliseconds(1)] };
    }

    [Test]
    public async Task A_use_is_kept_with_its_account_its_key_and_when()
    {
        Assert.That(await _keeper.HandleAsync(Body(AUse), CancellationToken.None), Is.True);
        Assert.That(_store.Kept, Is.EqualTo(new[] { new KeyUse("t-1", "0123456789abcdef", new DateTime(2026, 11, 4, 1, 0, 0, DateTimeKind.Utc)) }));
    }

    [TestCase("not json")]
    [TestCase("[]")]
    [TestCase("""{ "keyId": "k", "usedAt": "2026-11-04T01:00:00Z" }""")]
    [TestCase("""{ "tenantId": "t-1", "usedAt": "2026-11-04T01:00:00Z" }""")]
    [TestCase("""{ "tenantId": "t-1", "keyId": "k", "usedAt": "soon" }""")]
    [TestCase("""{ "tenantId": "t-1", "keyId": "k", "usedAt": 5 }""")]
    [TestCase("""{ "tenantId": "", "keyId": "k", "usedAt": "2026-11-04T01:00:00Z" }""")]
    [TestCase("""{ "tenantId": "t-1", "keyId": "", "usedAt": "2026-11-04T01:00:00Z" }""")]
    public async Task A_message_that_is_no_use_is_dropped(string body)
    {
        Assert.That(await _keeper.HandleAsync(Body(body), CancellationToken.None), Is.False);
        Assert.That(_store.Kept, Is.Empty);
    }

    [Test]
    public async Task A_use_the_store_refuses_is_dropped_and_one_it_cannot_take_yet_is_tried_again()
    {
        _store.Refusing = true;
        Assert.That(await _keeper.HandleAsync(Body(AUse), CancellationToken.None), Is.False);
        _store.Refusing = false;
        _store.Down = 2;
        Assert.That(await _keeper.HandleAsync(Body(AUse), CancellationToken.None), Is.True);
        Assert.That(_store.Kept, Has.Count.EqualTo(1));
    }
}
