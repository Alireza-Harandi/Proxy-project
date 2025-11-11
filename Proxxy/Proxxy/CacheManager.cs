using System.Collections.Concurrent;

namespace Proxxy;

public class CacheManager(int maxEntries = 100)
{
    private readonly ConcurrentDictionary<string, byte[]> _cache = new();
    private readonly LinkedList<string> _lruList = new();
    private readonly int _maxEntries = Math.Max(1, maxEntries);
    private readonly object _lock = new();
    
    
    public bool TryGet(string key, out byte[]? value)
    {
        if (_cache.TryGetValue(key, out value))
        {
            lock (_lock)
            {
                _lruList.Remove(key);
                _lruList.AddFirst(key);
            }

            return true;
        }

        return false;
    }
    
    public void Add(string key, byte[] value)
    {
        lock (_lock)
        {
            if (_cache.ContainsKey(key))
            {
                _cache[key] = value;
                _lruList.Remove(key);
                _lruList.AddFirst(key);
                return;
            }

            if (_cache.Count >= _maxEntries)
            {
                string lruKey = _lruList.Last!.Value;
                _lruList.RemoveLast();
                _cache.TryRemove(lruKey, out _);
            }

            _cache[key] = value;
            _lruList.AddFirst(key);
        }
    }


}