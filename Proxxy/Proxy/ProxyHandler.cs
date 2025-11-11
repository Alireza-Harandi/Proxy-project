using System.Net.Sockets;
using System.Text;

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
    
    public async Task HandleClientAsync(TcpClient client)
    {
        //client information(ip, port)
        string clientEndpoint = client.Client.RemoteEndPoint?.ToString() ?? "unknown";
        using (client)
        {
            try
            {
                using NetworkStream clientStream = client.GetStream();
                clientStream.ReadTimeout = 30_000;
                clientStream.WriteTimeout = 30_000;

                // Read full request headers from client
                var reader = new StreamReader(clientStream, Encoding.ASCII, false, 8192, leaveOpen: true);
                //GET http://example.com/path HTTP/1.1
                //CONNECT www.google.com:443 HTTP/1.1
                string? requestLine = await reader.ReadLineAsync().ConfigureAwait(false);
                if (string.IsNullOrEmpty(requestLine))
                    return;

                // Read headers
                //(names[], values[])
                var headers = await ReadHeadersAsync(reader).ConfigureAwait(false);

                _logger.Log($"{clientEndpoint} -> {requestLine}");
                Console.WriteLine($"[>] {clientEndpoint} : {requestLine}");

                if (requestLine.StartsWith("CONNECT", StringComparison.OrdinalIgnoreCase))
                {
                    await HandleConnectAsync(requestLine, clientStream, clientEndpoint).ConfigureAwait(false);
                }
                else
                {
                    await HandleHttpRequestAsync(requestLine, headers, clientStream, reader, clientEndpoint).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                _logger.Log($"Error handling client {clientEndpoint}: {ex.Message}");
            }
        }
    }
    
    private static async Task<(string[] names, string[] values)> ReadHeadersAsync(StreamReader reader)
    {
        var names = new List<string>();
        var values = new List<string>();

        string? line;
        while (!string.IsNullOrEmpty(line = await reader.ReadLineAsync().ConfigureAwait(false)))
        {
            int idx = line.IndexOf(':');
            if (idx > 0)
            {
                string name = line.Substring(0, idx).Trim();
                string value = line.Substring(idx + 1).Trim();
                names.Add(name);
                values.Add(value);
            }
        }
        return (names.ToArray(), values.ToArray());
    }
}