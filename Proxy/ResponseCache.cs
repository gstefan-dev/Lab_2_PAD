using StackExchange.Redis;

// Cache în Redis cu TTL (expirare) + invalidare la modificări.
// Dacă Redis e căzut, proxy-ul merge mai departe direct la nodurile DW (cache-ul e doar o optimizare).
public class ResponseCache
{
    public const string ListKey = "items:all";

    private readonly ConnectionMultiplexer _redis;
    private readonly TimeSpan _ttl;

    public ResponseCache(string connection, TimeSpan ttl)
    {
        var options = ConfigurationOptions.Parse(connection);
        options.AbortOnConnectFail = false; // proxy-ul pornește și fără Redis, se reconectează singur
        _redis = ConnectionMultiplexer.Connect(options);
        _ttl = ttl;
    }

    public bool IsConnected => _redis.IsConnected;
    public TimeSpan Ttl => _ttl;

    // /api/items → "items:all", /api/items/{id} → "item:{id}", altceva → nu se cache-uiește
    public static string? KeyFor(string path) => path.Trim('/').Split('/') switch
    {
        ["api", "items"] => ListKey,
        ["api", "items", var id] => ItemKey(id),
        _ => null
    };

    public static string ItemKey(string id) => $"item:{id}";

    public async Task<string?> GetAsync(string key)
    {
        if (!IsConnected) return null;
        try
        {
            var value = await _redis.GetDatabase().StringGetAsync(key);
            return value.HasValue ? value.ToString() : null;
        }
        catch { return null; }
    }

    public async Task SetAsync(string key, string value)
    {
        if (!IsConnected) return;
        try { await _redis.GetDatabase().StringSetAsync(key, value, _ttl); }
        catch { /* cache indisponibil – ignorăm */ }
    }

    public async Task InvalidateAsync(params string[] keys)
    {
        if (!IsConnected) return;
        try { await _redis.GetDatabase().KeyDeleteAsync(keys.Select(k => (RedisKey)k).ToArray()); }
        catch { /* TTL-ul limitează oricum cât timp poate rămâne o valoare veche */ }
    }
}
