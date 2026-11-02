// La fiecare 3s verifică /health pe toate nodurile. Un nod căzut iese din rotație,
// iar când revine e adăugat automat înapoi.
public class HealthChecker(LoadBalancer lb, IHttpClientFactory httpFactory, ILogger<HealthChecker> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var http = httpFactory.CreateClient("health");
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(3));
        do
        {
            await Task.WhenAll(lb.Backends.Select(b => CheckAsync(http, b, ct)));
        }
        while (await timer.WaitForNextTickAsync(ct));
    }

    private async Task CheckAsync(HttpClient http, Backend backend, CancellationToken ct)
    {
        bool ok;
        try
        {
            using var response = await http.GetAsync($"{backend.Url}/health", ct);
            ok = response.IsSuccessStatusCode;
        }
        catch
        {
            ok = false;
        }

        if (ok != backend.Healthy)
            log.LogWarning("Nodul {Url} este acum {State}", backend.Url, ok ? "UP" : "DOWN");
        backend.Healthy = ok;
    }
}
