using System.Threading.Channels;

// Replicare în 2 moduri:
//  1. PUSH  – imediat după o scriere locală, modificarea e trimisă tuturor peer-ilor (rapid, dar poate eșua).
//  2. PULL (anti-entropy) – la fiecare 5s, nodul cere de la fiecare peer modificările pe care nu le are încă.
//     Așa se recuperează tot ce s-a pierdut cât timp un nod a fost căzut sau rețeaua a fost partiționată.
public class Replicator(
    NodeInfo node, ItemStore store, HybridClock clock,
    IHttpClientFactory httpFactory, ILogger<Replicator> log) : BackgroundService
{
    private readonly Channel<Item> _outbox = Channel.CreateUnbounded<Item>();
    private readonly Dictionary<string, long> _cursors = new(); // peer → ultimul Seq primit de la el
    private volatile bool _partitioned;

    // Simulare de partiție de rețea (pentru demo): nodul nu trimite și nu primește replicări.
    public bool Partitioned { get => _partitioned; set => _partitioned = value; }

    public void Publish(Item item) => _outbox.Writer.TryWrite(item);

    protected override Task ExecuteAsync(CancellationToken ct) =>
        Task.WhenAll(PushLoop(ct), AntiEntropyLoop(ct));

    private async Task PushLoop(CancellationToken ct)
    {
        var http = httpFactory.CreateClient("peers");
        await foreach (var item in _outbox.Reader.ReadAllAsync(ct))
        {
            if (Partitioned) continue; // o va lua anti-entropy după refacerea rețelei

            await Task.WhenAll(node.Peers.Select(async peer =>
            {
                try { using var _ = await http.PostAsJsonAsync($"{peer}/internal/replicate", item, ct); }
                catch (Exception ex) { log.LogDebug("Push spre {Peer} eșuat: {Error}", peer, ex.Message); }
            }));
        }
    }

    private async Task AntiEntropyLoop(CancellationToken ct)
    {
        var http = httpFactory.CreateClient("peers");
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(5));

        while (await timer.WaitForNextTickAsync(ct))
        {
            if (Partitioned) continue;

            foreach (var peer in node.Peers)
            {
                try
                {
                    var after = _cursors.GetValueOrDefault(peer);
                    var page = await http.GetFromJsonAsync<ChangesPage>($"{peer}/internal/changes?after={after}", ct);
                    if (page is null) continue;

                    if (page.MaxSeq < after) after = 0; // peer-ul și-a pierdut baza → resincronizare completă

                    var applied = 0;
                    foreach (var change in page.Changes)
                    {
                        clock.Observe(change.Item.Version);
                        if (await store.ApplyAsync(change.Item)) applied++;
                        after = Math.Max(after, change.Seq);
                    }
                    _cursors[peer] = after;

                    if (applied > 0) log.LogInformation("Anti-entropy: {Count} modificări aplicate de la {Peer}", applied, peer);
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
                {
                    log.LogDebug("Anti-entropy cu {Peer} eșuat: {Error}", peer, ex.Message);
                }
            }
        }
    }
}
