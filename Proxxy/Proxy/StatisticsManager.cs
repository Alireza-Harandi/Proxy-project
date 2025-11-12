namespace Proxy;

public class StatisticsManager
{
    private int _totalRequests;
    private int _cacheHits;
    private int _blockedRequests;
    private int _activeClients;

    public void IncrementTotalRequests() => Interlocked.Increment(ref _totalRequests);
    public void IncrementCacheHits() => Interlocked.Increment(ref _cacheHits);
    public void IncrementBlockedRequests() => Interlocked.Increment(ref _blockedRequests);
    public void IncrementActiveClients() => Interlocked.Increment(ref _activeClients);
    public void DecrementActiveClients() => Interlocked.Decrement(ref _activeClients);

    public string GetHtmlReport()
    {
        return $"""
                <html>
                <head><title>Proxy Server Statistics</title></head>
                <body style="font-family:Segoe UI, sans-serif; margin: 20px;">
                    <h2>Proxy Server - Runtime Statistics</h2>
                    <ul>
                        <li><b>Total Requests:</b> {_totalRequests}</li>
                        <li><b>Cache Hits:</b> {_cacheHits}</li>
                        <li><b>Blocked Requests:</b> {_blockedRequests}</li>
                        <li><b>Active Clients:</b> {_activeClients}</li>
                    </ul>
                    <p>Last Updated: {DateTime.Now:yyyy-MM-dd HH:mm:ss}</p>
                </body>
                </html>
                """;
    }
}