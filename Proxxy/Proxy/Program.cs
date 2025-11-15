using System.Net;
using System.Net.Sockets;

namespace Proxy;

abstract class Program
{
    public static async Task Main(string[] args)
    {
        int port = 8080;
        if (args.Length > 0 && int.TryParse(args[0], out int p))
            port = p;

        TcpListener listener = new TcpListener(IPAddress.Any, port);
        listener.Start();
        Console.WriteLine($"[+] Proxy server started on port {port}");

        var rateLimiter = new RateLimiter(maxRequests: 10, window: TimeSpan.FromSeconds(20));
        var cache = new CacheManager(maxEntries: 50);
        var filter = new FilterManager("blacklist.txt");
        var logger = new Logger("proxy.log");
        var stats = new StatisticsManager();

        while (true)
        {
            try
            {
                TcpClient client = await listener.AcceptTcpClientAsync();
                _ = Task.Run(async () =>
                {
                    stats.IncrementActiveClients();
                    try
                    {
                        var handler = new ProxyHandler(cache, filter, logger, rateLimiter, stats);
                        await handler.HandleClientAsync(client);
                    }
                    finally
                    {
                        stats.DecrementActiveClients();
                    }
                });
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[!] Listener error: {ex.Message}");
            }
        }
    }
}