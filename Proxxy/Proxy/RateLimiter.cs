using System.Collections.Concurrent;

namespace Proxy;

public class RateLimiter(int maxRequests, TimeSpan window)
{
    private readonly ConcurrentDictionary<string, Queue<DateTime>> _requestLogs = new();
}