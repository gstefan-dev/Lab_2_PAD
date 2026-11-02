var builder = WebApplication.CreateBuilder(args);
var cfg = builder.Configuration;

var backends = (cfg["BACKENDS"] ?? "http://localhost:5001,http://localhost:5002,http://localhost:5003")
    .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
    .Select(url => new Backend(url.TrimEnd('/')))
    .ToList();

builder.Services.AddSingleton(new LoadBalancer(backends, cfg["LB_ALGORITHM"] ?? "round-robin"));
builder.Services.AddSingleton(new ResponseCache(
    cfg["REDIS"] ?? "localhost:6379",
    TimeSpan.FromSeconds(cfg.GetValue("CACHE_TTL_SECONDS", 30))));
builder.Services.AddSingleton(new ClientTracker(cfg.GetValue("MAX_CONNECTIONS_PER_CLIENT", 20)));
builder.Services.AddSingleton<ProxyHandler>();
builder.Services.AddHostedService<HealthChecker>();
builder.Services.AddHttpClient("backend", c => c.Timeout = TimeSpan.FromSeconds(5));
builder.Services.AddHttpClient("health", c => c.Timeout = TimeSpan.FromSeconds(1));

var app = builder.Build();

// Evidența conexiunilor fiecărui client + limită de cereri simultane
app.Use(async (ctx, next) =>
{
    var tracker = ctx.RequestServices.GetRequiredService<ClientTracker>();
    var client = ctx.Connection.RemoteIpAddress?.ToString() ?? "unknown";

    if (!tracker.TryEnter(client))
    {
        ctx.Response.StatusCode = StatusCodes.Status429TooManyRequests;
        await ctx.Response.WriteAsJsonAsync(new { error = "Prea multe cereri simultane de la acest client" });
        return;
    }

    try { await next(); }
    finally { tracker.Leave(client); }
});

// Starea proxy-ului: noduri, conexiuni active, clienți
app.MapGet("/proxy/stats", (LoadBalancer lb, ResponseCache cache, ClientTracker tracker) => new
{
    algorithm = lb.Algorithm,
    redisConnected = cache.IsConnected,
    cacheTtlSeconds = cache.Ttl.TotalSeconds,
    backends = lb.Backends.Select(b => new { url = b.Url, healthy = b.Healthy, active = b.Active, total = b.Total }),
    clients = tracker.Clients.Select(c => new
    {
        client = c.Key,
        active = c.Value.Active,
        total = c.Value.Total,
        rejected = c.Value.Rejected,
        lastSeen = c.Value.LastSeen
    })
});

// Tot ce e sub /api merge spre nodurile DW
app.Map("/api/{**rest}", (HttpContext ctx, ProxyHandler proxy) => proxy.HandleAsync(ctx));

app.Run();
