using System.Collections.Concurrent;

namespace Proxy;

public class CacheManager
{
    private record CacheEntry(byte[] Data, string? ETag);

    private readonly ConcurrentDictionary<string, CacheEntry> _cache = new();
    private readonly LinkedList<string> _lruList = new();
    private readonly int _maxEntries;
    private readonly object _lock = new();

    public CacheManager(int maxEntries = 100)
    {
        _maxEntries = Math.Max(1, maxEntries);
    }

    public bool TryGet(string key, out byte[]? value, out string? etag)
    {
        // lock to make LRU list + dictionary access consistent
        lock (_lock)
        {
            if (_cache.TryGetValue(key, out CacheEntry? entry))
            {
                // move to front
                _lruList.Remove(key);
                _lruList.AddFirst(key);

                value = entry.Data;
                etag = entry.ETag;
                return true;
            }

            value = null;
            etag = null;
            return false;
        }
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
                // evict last
                var last = _lruList.Last;
                if (last != null)
                {
                    string lruKey = last.Value;
                    _lruList.RemoveLast();
                    _cache.TryRemove(lruKey, out _);
                }
            }

            _cache[key] = new CacheEntry(value, etag);
            _lruList.AddFirst(key);
        }
    }
}