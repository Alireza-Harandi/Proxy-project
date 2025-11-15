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

   
}