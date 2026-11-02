// Ceas hibrid (Hybrid Logical Clock, varianta simplă):
//  - Next(): max(ora curentă în ms, ultima valoare + 1) → mereu crescător, chiar dacă ceasul sistemului sare înapoi
//  - Observe(): când primim o versiune de la alt nod, "sărim" peste ea
// Consecință: o modificare făcută DUPĂ ce nodul a văzut altă modificare are mereu versiune mai mare
// (cauzalitatea e respectată), chiar dacă ceasurile nodurilor nu sunt perfect sincronizate.
public class HybridClock
{
    private long _last;
    private readonly object _lock = new();

    public long Next()
    {
        lock (_lock)
        {
            _last = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), _last + 1);
            return _last;
        }
    }

    public void Observe(long remoteVersion)
    {
        lock (_lock) _last = Math.Max(_last, remoteVersion);
    }
}
