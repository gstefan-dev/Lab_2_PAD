public class Backend(string url)
{
    private int _active;
    private long _total;

    public string Url { get; } = url;
    public volatile bool Healthy = true;

    public int Active => _active;               // cereri în curs (pentru least-connections)
    public long Total => Interlocked.Read(ref _total);

    public void Begin() { Interlocked.Increment(ref _active); Interlocked.Increment(ref _total); }
    public void End() => Interlocked.Decrement(ref _active);
}

public class LoadBalancer(List<Backend> backends, string algorithm)
{
    private int _next = -1;

    public IReadOnlyList<Backend> Backends => backends;
    public string Algorithm => algorithm;

    // Alege un nod sănătos care n-a fost deja încercat pentru cererea curentă.
    public Backend? Pick(IReadOnlySet<Backend> alreadyTried)
    {
        var candidates = backends.Where(b => b.Healthy && !alreadyTried.Contains(b)).ToList();

        // Ultima șansă: dacă toate par căzute, încercăm oricum nodurile neîncercate.
        if (candidates.Count == 0)
            candidates = backends.Where(b => !alreadyTried.Contains(b)).ToList();
        if (candidates.Count == 0)
            return null;

        return algorithm switch
        {
            "least-connections" => candidates.MinBy(b => b.Active),
            "random" => candidates[Random.Shared.Next(candidates.Count)],
            _ => candidates[(int)((uint)Interlocked.Increment(ref _next) % (uint)candidates.Count)] // round-robin
        };
    }
}
