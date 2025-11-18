using System.Collections.Concurrent;

namespace Proxy;

public class RateLimiter
{
    private readonly int _maxRequests;
    private readonly TimeSpan _window;
    private readonly ConcurrentDictionary<string, Queue<DateTime>> _requestLogs = new();

    public RateLimiter(int maxRequests = 10, TimeSpan? window = null)
    {
        _maxRequests = Math.Max(1, maxRequests);
        _window = window ?? TimeSpan.FromSeconds(20);
    }

    public bool IsAllowed(string ip)
    {
        var now = DateTime.UtcNow;
        var queue = _requestLogs.GetOrAdd(ip, _ => new Queue<DateTime>());

        lock (queue)
        {
            while (queue.Count > 0 && (now - queue.Peek()) > _window)
                queue.Dequeue();

            if (queue.Count < _maxRequests)
            {
                queue.Enqueue(now);
                return true;
            }

            return false;
        }
    }
}