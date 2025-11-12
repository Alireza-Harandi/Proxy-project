using System.Collections.Concurrent;

namespace Proxy;

public class RateLimiter(int maxRequests, TimeSpan window)
{
    private readonly ConcurrentDictionary<string, Queue<DateTime>> _requestLogs = new();
    
    public bool IsAllowed(string ip)
    {
        var now = DateTime.UtcNow;
        var queue = _requestLogs.GetOrAdd(ip, _ => new Queue<DateTime>());

        lock (queue)
        {
            //delete old request
            while (queue.Count > 0 && (now - queue.Peek()) > window)
            {
                queue.Dequeue();
            }
            
            //check
            if (queue.Count < maxRequests)
            {
                queue.Enqueue(now);
                return true;
            }

            return false;
        }
    }
}