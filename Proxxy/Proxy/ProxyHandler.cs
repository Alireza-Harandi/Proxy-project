namespace Proxy;

public class ProxyHandler
{
    private readonly CacheManager _cache;
    private readonly FilterManager _filter;
    private readonly Logger _logger;
    private const int BufferSize = 8192;

    public ProxyHandler(CacheManager cache, FilterManager filter, Logger logger)
    {
        _cache = cache;
        _filter = filter;
        _logger = logger;
    }
}