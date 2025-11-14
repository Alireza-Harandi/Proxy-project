using System.Net.Sockets;
using System.Text;

namespace Proxy;

public class ProxyHandler(CacheManager cache, FilterManager filter, Logger logger, RateLimiter rateLimiter, StatisticsManager statisticsManager)
{
    private const int BufferSize = 8192;

    // [NEW]
    private static int _totalRequests = 0;
    private static int _cacheHits = 0;
    private static int _blockedRequests = 0;
    private static int _activeClients = 0;
    private static readonly object _statsLock = new();

    public async Task HandleClientAsync(TcpClient client)
    {
        //client information(ip, port)
        string clientEndpoint = client.Client.RemoteEndPoint?.ToString() ?? "unknown";

        //check request limit
        if (!rateLimiter.IsAllowed(clientEndpoint.Split(':').First()))
        {
            await SendRateLimitExceededAsync(client);
            return;
        }

        Interlocked.Increment(ref _activeClients); // [NEW]
        
        using (client)
        {
            try
            {
                await using NetworkStream clientStream = client.GetStream();
                clientStream.ReadTimeout = 30_000;
                clientStream.WriteTimeout = 30_000;

                var reader = new StreamReader(clientStream, Encoding.ASCII, false, 8192, leaveOpen: true);

                // [NEW] Keep-Alive loop
                bool keepAlive = true;
                while (keepAlive)
                {
                    // Read full request headers from client
                    string? requestLine = await reader.ReadLineAsync().ConfigureAwait(false);
                    if (string.IsNullOrEmpty(requestLine))
                        break;

                    var headers = await ReadHeadersAsync(reader).ConfigureAwait(false);
                    Interlocked.Increment(ref _totalRequests); // [NEW]

                    logger.Log($"{clientEndpoint} -> {requestLine}");
                    Console.WriteLine($"[>] {clientEndpoint} : {requestLine}");

                    // [NEW] Statistics page endpoint
                    if (requestLine.StartsWith("GET /proxy-stats", StringComparison.OrdinalIgnoreCase))
                    {
                        await SendStatsPageAsync(clientStream);
                        break;
                    }
                    
                    // [NEW] Detect statistics page
                    if (requestLine.IndexOf("proxy-stats", StringComparison.OrdinalIgnoreCase) >= 0
                        || GetHeaderValue(headers, "Host")?.Equals("proxy-stats", StringComparison.OrdinalIgnoreCase) == true)
                    {
                        await SendStatsPageAsync(clientStream);
                        return;
                    }


                    if (requestLine.StartsWith("CONNECT", StringComparison.OrdinalIgnoreCase))
                    {
                        await HandleConnectAsync(requestLine, clientStream, clientEndpoint).ConfigureAwait(false);
                    }
                    else
                    {
                        await HandleHttpRequestAsync(requestLine, headers, clientStream, reader, clientEndpoint)
                            .ConfigureAwait(false);
                    }

                    string? connectionHeader = GetHeaderValue(headers, "Connection"); // [NEW]
                    keepAlive = connectionHeader?.Equals("keep-alive", StringComparison.OrdinalIgnoreCase) ?? false;
                    if (!keepAlive)
                        break;
                }
            }
            catch (Exception ex)
            {
                logger.Log($"Error handling client {clientEndpoint}: {ex.Message}");
            }
        }

        Interlocked.Decrement(ref _activeClients); // [NEW]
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

    private async Task HandleHttpRequestAsync(string requestLine, (string[] names, string[] values) headers,
        NetworkStream clientStream, StreamReader clientReader, string clientEndpoint)
    {
        // GET http://example.com/path HTTP/1.1 OR GET /path HTTP/1.1
        string[] parts = requestLine.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 3) return;

        string method = parts[0];
        string uri = parts[1]; // absolute URI or absolute path
        string version = parts[2];

        string? host = GetHeaderValue(headers, "Host");
        if (string.IsNullOrEmpty(host))
        {
            if (uri.StartsWith("http://", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    var u = new Uri(uri);
                    host = u.Host + (u.IsDefaultPort ? "" : $":{u.Port}");
                }
                catch
                {
                }
            }
        }

        if (string.IsNullOrEmpty(host))
        {
            var bad = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(bad), 0, bad.Length).ConfigureAwait(false);
            return;
        }

        string hostOnly = host.Split(':')[0];
        if (filter.IsBlocked(hostOnly))
        {
            var resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(resp), 0, resp.Length).ConfigureAwait(false);
            logger.Log($"Blocked {method} {uri} from {clientEndpoint}");
            Interlocked.Increment(ref _blockedRequests); // [NEW]
            return;
        }

        string[] hp = host.Split(':', 2);
        string hostname = hp[0];
        int port = hp.Length > 1 && int.TryParse(hp[1], out int parsed) ? parsed : 80;

// Normalize path
        string path = uri;
        if (uri.StartsWith("http://", StringComparison.OrdinalIgnoreCase) ||
            uri.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
        {
            try
            {
                var u = new Uri(uri);
                path = u.PathAndQuery;
            }
            catch
            {
                // ignore
            }
        }

// Build normalized cache key   <-- این بخش جدید است و بدون ارور
        string cacheKey = $"{hostname}:{port}{path}";
        string? cachedEtag = null;
        byte[]? cachedResponse = null;
        if (cacheKey != null && cache.TryGet(cacheKey, out cachedResponse, out cachedEtag))
        {
            logger.Log($"Cache entry found for {uri} with ETag={cachedEtag ?? "none"}");
            Interlocked.Increment(ref _cacheHits); // [NEW]
        }

        hp = host.Split(':', 2);
        hostname = hp[0];
         port = hp.Length > 1 && int.TryParse(hp[1], out int parsedPort) ? parsedPort : 80;

        try
        {
            using TcpClient server = new TcpClient();
            await server.ConnectAsync(hostname, port).ConfigureAwait(false);
            using NetworkStream serverStream = server.GetStream();

            path = uri;
            if (uri.StartsWith("http://", StringComparison.OrdinalIgnoreCase) ||
                uri.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    var u = new Uri(uri);
                    path = u.PathAndQuery;
                }
                catch
                {
                }
            }

            string forwardRequestLine = $"{method} {path} {version}\r\n";
            await serverStream.WriteAsync(Encoding.ASCII.GetBytes(forwardRequestLine)).ConfigureAwait(false);

            for (int i = 0; i < headers.names.Length; i++)
            {
                string name = headers.names[i];
                string value = headers.values[i];

                if (string.Equals(name, "Proxy-Connection", StringComparison.OrdinalIgnoreCase))
                    continue;
                if (string.Equals(name, "Connection", StringComparison.OrdinalIgnoreCase))
                    value = "close";

                string headerLine = $"{name}: {value}\r\n";
                await serverStream.WriteAsync(Encoding.ASCII.GetBytes(headerLine)).ConfigureAwait(false);
            }

            if (cachedEtag != null)
            {
                string ifNoneMatchHeader = $"If-None-Match: {cachedEtag}\r\n";
                await serverStream.WriteAsync(Encoding.ASCII.GetBytes(ifNoneMatchHeader)).ConfigureAwait(false);
            }

// پایان هدرها — خیلی مهم
            await serverStream.WriteAsync(Encoding.ASCII.GetBytes("\r\n")).ConfigureAwait(false);

// اگر body داشت، فقط زمانی بفرست که cachedEtag == null باشد
            if (cachedEtag == null &&
                int.TryParse(GetHeaderValue(headers, "Content-Length"), out int contentLength) &&
                contentLength > 0)
            {
                char[] buffer = new char[8192];
                int remaining = contentLength;
                while (remaining > 0)
                {
                    int toRead = Math.Min(buffer.Length, remaining);
                    int read = await clientReader.ReadAsync(buffer, 0, toRead).ConfigureAwait(false);
                    if (read == 0) break;
                    byte[] bytes = Encoding.ASCII.GetBytes(buffer, 0, read);
                    await serverStream.WriteAsync(bytes, 0, bytes.Length).ConfigureAwait(false);
                    remaining -= read;
                }
            }

            using var ms = new MemoryStream();
            byte[] respBuffer = new byte[BufferSize];
            int r;
            while ((r = await serverStream.ReadAsync(respBuffer, 0, respBuffer.Length).ConfigureAwait(false)) > 0)
            {
                ms.Write(respBuffer, 0, r);
            }

            byte[] fullResponse = ms.ToArray();
            string responseText = Encoding.ASCII.GetString(fullResponse);

            if (cachedEtag != null && responseText.StartsWith("HTTP/1.1 304"))
            {
                await clientStream.WriteAsync(cachedResponse!, 0, cachedResponse!.Length).ConfigureAwait(false);
                logger.Log($"ETag cache HIT (304 Not Modified): {uri}");
                return;
            }

            await clientStream.WriteAsync(fullResponse, 0, fullResponse.Length).ConfigureAwait(false);

            string? newEtag = ExtractETag(responseText);
            if (cacheKey != null)
            {
                cache.Add(cacheKey, fullResponse, newEtag);

                logger.Log(cachedEtag != null
                    ? $"Cached {uri} UPDATED with ETag={newEtag ?? "none"}"
                    : $"Cached {uri} ADDED with ETag={newEtag ?? "none"}");
            }

            logger.Log($"Proxied {method} {uri} for {clientEndpoint} -> {hostname}:{port}");
        }
        catch (Exception ex)
        {
            logger.Log($"Error proxying {uri} for {clientEndpoint}: {ex.Message}");
            try
            {
                var resp = "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n";
                await clientStream.WriteAsync(Encoding.ASCII.GetBytes(resp), 0, resp.Length).ConfigureAwait(false);
            }
            catch
            {
            }
        }
    }

    private static string? GetHeaderValue((string[] names, string[] values) headers, string key)
    {
        for (int i = 0; i < headers.names.Length; i++)
        {
            if (string.Equals(headers.names[i], key, StringComparison.OrdinalIgnoreCase))
                return headers.values[i];
        }

        return null;
    }

    private async Task HandleConnectAsync(string requestLine, NetworkStream clientStream, string clientEndpoint)
    {
        string[] parts = requestLine.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 2)
        {
            return;
        }

        string hostPort = parts[1];
        string[] hp = hostPort.Split(':', 2);
        string host = hp[0];
        int port = hp.Length > 1 && int.TryParse(hp[1], out int p) ? p : 443;

        if (filter.IsBlocked(host))
        {
            var resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
            byte[] respBytes = Encoding.ASCII.GetBytes(resp);
            await clientStream.WriteAsync(respBytes, 0, respBytes.Length).ConfigureAwait(false);
            logger.Log($"Blocked CONNECT to {host}:{port} from {clientEndpoint}");
            Interlocked.Increment(ref _blockedRequests); // [NEW]
            return;
        }

        TcpClient server = new TcpClient();
        try
        {
            await server.ConnectAsync(host, port).ConfigureAwait(false);
            var ok = "HTTP/1.1 200 Connection established\r\n\r\n";
            byte[] okBytes = Encoding.ASCII.GetBytes(ok);
            await clientStream.WriteAsync(okBytes, 0, okBytes.Length).ConfigureAwait(false);

            using NetworkStream serverStream = server.GetStream();

            var cts = new CancellationTokenSource();
            Task t1 = RelayStreamsAsync(clientStream, serverStream, cts.Token);
            Task t2 = RelayStreamsAsync(serverStream, clientStream, cts.Token);

            await Task.WhenAny(t1, t2).ConfigureAwait(false);
            cts.Cancel();
            await Task.WhenAll(t1.ContinueWith(_ => { }), t2.ContinueWith(_ => { })).ConfigureAwait(false);

            logger.Log($"Tunneled {host}:{port} for {clientEndpoint}");
        }
        catch (Exception ex)
        {
            logger.Log($"CONNECT error {host}:{port} - {ex.Message}");
            try
            {
                var resp = "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n";
                byte[] respBytes = Encoding.ASCII.GetBytes(resp);
                await clientStream.WriteAsync(respBytes, 0, respBytes.Length).ConfigureAwait(false);
            }
            catch
            {
            }
        }
        finally
        {
            server.Close();
        }
    }

    private async Task RelayStreamsAsync(NetworkStream input, NetworkStream output, CancellationToken ct)
    {
        byte[] buffer = new byte[BufferSize];
        try
        {
            while (!ct.IsCancellationRequested)
            {
                int read = await input.ReadAsync(buffer, 0, buffer.Length, ct).ConfigureAwait(false);
                if (read == 0) break;
                await output.WriteAsync(buffer, 0, read, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (IOException)
        {
        }
        catch (Exception)
        {
        }
    }

    private async Task SendRateLimitExceededAsync(TcpClient client)
    {
        string response = "HTTP/1.1 429 Too Many Requests\r\n" +
                          "Content-Type: text/plain\r\n" +
                          "Connection: close\r\n" +
                          "\r\n" +
                          "Rate limit exceeded. Please try again later.";

        byte[] buffer = Encoding.ASCII.GetBytes(response);
        await client.GetStream().WriteAsync(buffer, 0, buffer.Length);
        client.Close();
    }

    private static string? ExtractETag(string httpResponse)
    {
        var headersEnd = httpResponse.IndexOf("\r\n\r\n", StringComparison.Ordinal);
        if (headersEnd < 0) return null;

        var headers = httpResponse.Substring(0, headersEnd)
            .Split("\r\n", StringSplitOptions.RemoveEmptyEntries);

        foreach (var h in headers)
        {
            if (h.StartsWith("ETag", StringComparison.OrdinalIgnoreCase))
            {
                int idx = h.IndexOf(':');
                if (idx > 0)
                    return h.Substring(idx + 1).Trim();
                
            }
        }
        return null;
    }


    // [NEW] Statistics page sender
    
    private async Task SendStatsPageAsync(NetworkStream stream)
    {
        string html;
        lock (_statsLock)
        {
            html = $"""
                    <html><body style='font-family:Segoe UI, sans-serif; margin:20px;'>
                    <h2>Proxy Statistics</h2>
                    <ul>
                    <li><b>Total Requests:</b> {_totalRequests}</li>
                    <li><b>Cache Hits:</b> {_cacheHits}</li>
                    <li><b>Blocked Requests:</b> {_blockedRequests}</li>
                    <li><b>Active Clients:</b> {_activeClients}</li>
                    </ul>
                    <p>Updated: {DateTime.Now:yyyy-MM-dd HH:mm:ss}</p>
                    </body></html>
                    """;
        }

        string header = $"HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {Encoding.UTF8.GetByteCount(html)}\r\nConnection: close\r\n\r\n";
        await stream.WriteAsync(Encoding.ASCII.GetBytes(header));
        await stream.WriteAsync(Encoding.UTF8.GetBytes(html));
    }
}
