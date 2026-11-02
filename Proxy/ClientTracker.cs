using System.Collections.Concurrent;

// Evidența conexiunilor clienților: câte cereri are fiecare client în curs, câte a făcut în total,
// câte au fost respinse. Un client nu poate avea mai mult de N cereri simultane (protecție la abuz).
public class ClientTracker(int maxConcurrentPerClient)
{
    public class Stats
    {
        public int Active;
        public long Total;
        public long Rejected;
        public DateTime LastSeen;
    }

    private readonly ConcurrentDictionary<string, Stats> _clients = new();

    public IReadOnlyDictionary<string, Stats> Clients => _clients;
    public int MaxConcurrentPerClient => maxConcurrentPerClient;

    public bool TryEnter(string client)
    {
        var s = _clients.GetOrAdd(client, _ => new Stats());
        s.LastSeen = DateTime.UtcNow;

        if (Interlocked.Increment(ref s.Active) > maxConcurrentPerClient)
        {
            Interlocked.Decrement(ref s.Active);
            Interlocked.Increment(ref s.Rejected);
            return false;
        }

        Interlocked.Increment(ref s.Total);
        return true;
    }

    public void Leave(string client)
    {
        if (_clients.TryGetValue(client, out var s))
            Interlocked.Decrement(ref s.Active);
    }
}
