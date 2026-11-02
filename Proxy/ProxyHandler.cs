using System.Text.Json;
using System.Text.Json.Nodes;

// Smart proxy: cache → load balancing → failover pe alt nod dacă nodul ales nu răspunde.
public class ProxyHandler(LoadBalancer lb, ResponseCache cache, IHttpClientFactory httpFactory, ILogger<ProxyHandler> log)
{
    public async Task HandleAsync(HttpContext ctx)
    {
        var request = ctx.Request;
        var cacheKey = ResponseCache.KeyFor(request.Path);
        var cacheableGet = HttpMethods.IsGet(request.Method) && cacheKey is not null;

        // 1. Cache – doar pentru GET
        if (cacheableGet && await cache.GetAsync(cacheKey!) is { } cached)
        {
            ctx.Response.Headers["X-Cache"] = "HIT";
            ctx.Response.ContentType = "application/json";
            await ctx.Response.WriteAsync(cached);
            return;
        }

        // 2. Citim body-ul o singură dată, ca să-l putem retrimite altui nod la failover
        using var buffer = new MemoryStream();
        await request.Body.CopyToAsync(buffer, ctx.RequestAborted);
        var body = buffer.ToArray();

        // 3. Load balancing + failover
        var tried = new HashSet<Backend>();
        while (lb.Pick(tried) is { } backend)
        {
            tried.Add(backend);
            backend.Begin();
            try
            {
                using var response = await SendAsync(ctx, backend, body);
                var content = await response.Content.ReadAsStringAsync(ctx.RequestAborted);

                await UpdateCacheAsync(request.Method, cacheKey, (int)response.StatusCode, content);
                await WriteResponseAsync(ctx, response, backend, content, cacheableGet);
                return;
            }
            catch (Exception ex) when (ex is HttpRequestException
                                       || (ex is TaskCanceledException && !ctx.RequestAborted.IsCancellationRequested))
            {
                // Nodul a căzut / nu răspunde → îl scoatem din rotație și încercăm următorul.
                // HealthChecker-ul îl readuce când își revine.
                backend.Healthy = false;
                log.LogWarning("Nodul {Url} nu răspunde ({Error}) → încercăm alt nod", backend.Url, ex.Message);
            }
            finally
            {
                backend.End();
            }
        }

        ctx.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
        await ctx.Response.WriteAsJsonAsync(new { error = "Niciun nod Data Warehouse nu este disponibil" });
    }

    private Task<HttpResponseMessage> SendAsync(HttpContext ctx, Backend backend, byte[] body)
    {
        var message = new HttpRequestMessage(
            new HttpMethod(ctx.Request.Method),
            $"{backend.Url}{ctx.Request.Path}{ctx.Request.QueryString}");

        if (body.Length > 0)
        {
            message.Content = new ByteArrayContent(body);
            if (ctx.Request.ContentType is { } contentType)
                message.Content.Headers.TryAddWithoutValidation("Content-Type", contentType);
        }
        message.Headers.TryAddWithoutValidation("X-Forwarded-For", ctx.Connection.RemoteIpAddress?.ToString());

        return httpFactory.CreateClient("backend").SendAsync(message, ctx.RequestAborted);
    }

    private async Task UpdateCacheAsync(string method, string? key, int status, string content)
    {
        if (key is null || status >= 400) return;

        if (HttpMethods.IsGet(method))
        {
            await cache.SetAsync(key, content); // MISS → salvăm cu TTL
            return;
        }

        // Scriere reușită → lista din cache nu mai e validă
        await cache.InvalidateAsync(ResponseCache.ListKey);

        if (HttpMethods.IsDelete(method))
        {
            await cache.InvalidateAsync(key);
            return;
        }

        // POST/PUT: punem direct noua versiune în cache (write-through). Altfel, un GET imediat
        // după scriere ar putea ajunge pe un nod care n-a primit încă replicarea și ar cache-ui date vechi.
        try
        {
            if (JsonNode.Parse(content)?["id"]?.GetValue<string>() is { } id)
                await cache.SetAsync(ResponseCache.ItemKey(id), content);
        }
        catch (JsonException) { }
    }

    private static async Task WriteResponseAsync(HttpContext ctx, HttpResponseMessage response, Backend backend, string content, bool cacheable)
    {
        ctx.Response.StatusCode = (int)response.StatusCode;
        ctx.Response.Headers["X-Backend"] = backend.Url;
        if (response.Headers.TryGetValues("X-Node", out var nodes)) ctx.Response.Headers["X-Node"] = nodes.First();
        if (response.Headers.Location is { } location) ctx.Response.Headers.Location = location.ToString();
        if (cacheable) ctx.Response.Headers["X-Cache"] = "MISS";

        if (content.Length > 0)
        {
            ctx.Response.ContentType = response.Content.Headers.ContentType?.ToString() ?? "application/json";
            await ctx.Response.WriteAsync(content);
        }
    }
}
