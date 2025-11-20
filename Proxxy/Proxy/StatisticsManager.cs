namespace Proxy;

public class StatisticsManager
{
    private long _totalRequests;
    private long _cacheHits;
    private long _blockedRequests;
    private long _activeClients;
    
    public void IncrementTotalRequests() => Interlocked.Increment(ref _totalRequests);
    public void IncrementCacheHits() => Interlocked.Increment(ref _cacheHits);
    public void IncrementBlockedRequests() => Interlocked.Increment(ref _blockedRequests);
    public void IncrementActiveClients() => Interlocked.Increment(ref _activeClients);
    public void DecrementActiveClients() => Interlocked.Decrement(ref _activeClients);
    
    public long TotalRequests => Interlocked.Read(ref _totalRequests);
    public long CacheHits => Interlocked.Read(ref _cacheHits);
    public long BlockedRequests => Interlocked.Read(ref _blockedRequests);
    public long ActiveClients => Interlocked.Read(ref _activeClients);

   
}