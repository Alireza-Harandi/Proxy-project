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
        lock (_lock)
        {
            if (_cache.TryGetValue(key, out CacheEntry? entry))
            {
                // hit, move to front
                _lruList.Remove(key);
                _lruList.AddFirst(key);

                value = entry.Data;
                etag = entry.ETag;
                return true;
            }
            
            // miss
            value = null;
            etag = null;
            return false;
        }
    }

    public void Add(string key, byte[] value, string? etag)
    {
        lock (_lock)
        {
            // update
            if (_cache.ContainsKey(key))
            {
                _cache[key] = new CacheEntry(value, etag);
                _lruList.Remove(key);
                _lruList.AddFirst(key);
                return;
            }

            // check capacity
            if (_cache.Count >= _maxEntries)
            {
                var last = _lruList.Last;
                if (last != null)
                {
                    string lruKey = last.Value;
                    _lruList.RemoveLast();
                    _cache.TryRemove(lruKey, out _);
                }
            }

            // add
            _cache[key] = new CacheEntry(value, etag);
            _lruList.AddFirst(key);
        }
    }
}