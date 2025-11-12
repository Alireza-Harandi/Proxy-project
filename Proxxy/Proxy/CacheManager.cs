using System.Collections.Concurrent;

namespace Proxy;

public class CacheManager(int maxEntries = 100)
{
    private record CacheEntry(byte[] Data, string? ETag);
    
    private readonly ConcurrentDictionary<string, CacheEntry> _cache = new();
    private readonly LinkedList<string> _lruList = new();
    private readonly int _maxEntries = Math.Max(1, maxEntries);
    private readonly object _lock = new();
    
    
    public bool TryGet(string key, out byte[]? value, out string? etag)
    {
        if (_cache.TryGetValue(key, out CacheEntry? entry))
        {
            lock (_lock)
            {
                _lruList.Remove(key);
                _lruList.AddFirst(key);
            }
            
            value = entry.Data;
            etag = entry.ETag;
            return true;
        }
        
        value = null;
        etag = null;
        return false;
    }
    
    public void Add(string key, byte[] value, string? etag)
    {
        lock (_lock)
        {
            if (_cache.ContainsKey(key))
            {
                _cache[key] = new CacheEntry(value, etag);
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

            _cache[key] = new CacheEntry(value, etag);
            _lruList.AddFirst(key);
        }
    }
}