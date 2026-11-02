var builder = WebApplication.CreateBuilder(args);
var cfg = builder.Configuration;

var node = new NodeInfo(
    cfg["NODE_ID"] ?? "dw1",
    (cfg["PEERS"] ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));

builder.Services.AddSingleton(node);
builder.Services.AddSingleton(new ItemStore(cfg["DB_PATH"] ?? $"{node.Id}.db"));
builder.Services.AddSingleton<HybridClock>();
builder.Services.AddSingleton<Replicator>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<Replicator>());
builder.Services.AddHttpClient("peers", c => c.Timeout = TimeSpan.FromSeconds(3));

var app = builder.Build();

// Fiecare răspuns spune ce nod l-a procesat (se vede load balancing-ul).
app.Use(async (ctx, next) =>
{
    ctx.Response.Headers["X-Node"] = node.Id;
    await next();
});

app.MapGet("/health", () => new { node = node.Id, status = "ok" });

// ===================== API public (GET, POST, PUT, DELETE) =====================
// Kestrel procesează cererile concurent; scrierile în DB sunt serializate în ItemStore.
var items = app.MapGroup("/api/items");

items.MapGet("/", (ItemStore store) => store.GetAll());

items.MapGet("/{id}", (string id, ItemStore store) =>
    store.Get(id) is { Deleted: false } item
        ? Results.Ok(item)
        : Results.NotFound(new { error = $"Item-ul '{id}' nu există" }));

items.MapPost("/", async (ItemInput input, ItemStore store, HybridClock clock, Replicator repl) =>
{
    if (Validate(input) is { } error) return Results.BadRequest(new { error });

    var item = new Item(Guid.NewGuid().ToString("N"), input.Name!.Trim(), input.Value ?? "", clock.Next(), node.Id, Deleted: false);
    await store.ApplyAsync(item);
    repl.Publish(item);
    return Results.Created($"/api/items/{item.Id}", item);
});

items.MapPut("/{id}", async (string id, ItemInput input, ItemStore store, HybridClock clock, Replicator repl) =>
{
    if (Validate(input) is { } error) return Results.BadRequest(new { error });
    if (store.Get(id) is not { Deleted: false }) return Results.NotFound(new { error = $"Item-ul '{id}' nu există" });

    var item = new Item(id, input.Name!.Trim(), input.Value ?? "", clock.Next(), node.Id, Deleted: false);
    await store.ApplyAsync(item);
    repl.Publish(item);
    return Results.Ok(item);
});

items.MapDelete("/{id}", async (string id, ItemStore store, HybridClock clock, Replicator repl) =>
{
    if (store.Get(id) is not { Deleted: false } current) return Results.NotFound(new { error = $"Item-ul '{id}' nu există" });

    var tombstone = current with { Version = clock.Next(), NodeId = node.Id, Deleted = true };
    await store.ApplyAsync(tombstone);
    repl.Publish(tombstone);
    return Results.NoContent();
});

// ===================== API intern (replicare între noduri) =====================
var internalApi = app.MapGroup("/internal");

internalApi.MapPost("/replicate", async (Item item, ItemStore store, HybridClock clock, Replicator repl) =>
{
    if (repl.Partitioned) return Results.StatusCode(503);
    clock.Observe(item.Version);
    return Results.Ok(new { applied = await store.ApplyAsync(item) });
});

internalApi.MapGet("/changes", (long after, ItemStore store, Replicator repl) =>
    repl.Partitioned ? Results.StatusCode(503) : Results.Ok(store.GetChangesAfter(after)));

// Starea brută (inclusiv tombstone-uri) – pentru a compara nodurile între ele.
internalApi.MapGet("/items", (ItemStore store) => store.GetAll(includeDeleted: true));
internalApi.MapGet("/items/{id}", (string id, ItemStore store) =>
    store.Get(id) is { } item ? Results.Ok(item) : Results.NotFound());

// on = nodul e "izolat" de ceilalți; off = rețeaua e refăcută
internalApi.MapPost("/partition/{state}", (string state, Replicator repl) =>
{
    repl.Partitioned = state == "on";
    return new { node = node.Id, partitioned = repl.Partitioned };
});

app.Run();

// Cereri invalide → 400 cu mesaj clar (JSON stricat sau body lipsă → 400 automat din ASP.NET Core).
static string? Validate(ItemInput input) =>
    string.IsNullOrWhiteSpace(input.Name) ? "Câmpul 'name' este obligatoriu" :
    input.Name.Length > 100 ? "'name' poate avea maxim 100 de caractere" :
    (input.Value?.Length ?? 0) > 1000 ? "'value' poate avea maxim 1000 de caractere" :
    null;
