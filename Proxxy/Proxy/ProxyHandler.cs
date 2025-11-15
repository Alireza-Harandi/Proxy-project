using System.Net.Sockets;
using System.Text;

namespace Proxy;

// Main proxy handler class responsible for handling each client connection.
public class ProxyHandler(CacheManager cache, FilterManager filter, Logger logger, RateLimiter rateLimiter, StatisticsManager statisticsManager)
{
    private const int BufferSize = 8192;

    //  Global counters for statistics page
    private static int _totalRequests = 0;      
    private static int _cacheHits = 0;         
    private static int _blockedRequests = 0;       
    private static int _activeClients = 0;       
    private static readonly object _statsLock = new(); 

    public async Task HandleClientAsync(TcpClient client)
    {
        // Extract client IP:port info
        string clientEndpoint = client.Client.RemoteEndPoint?.ToString() ?? "unknown";

        // Rate limiting check — denies request if client exceeded allowed request frequency
        if (!rateLimiter.IsAllowed(clientEndpoint.Split(':').First()))
        {
            await SendRateLimitExceededAsync(client);
            return;
        }

        // Increase the number of active clients
        Interlocked.Increment(ref _activeClients); 

        using (client)
        {
            try
            {
                // Get client network stream
                await using NetworkStream clientStream = client.GetStream();
                clientStream.ReadTimeout = 30_000;
                clientStream.WriteTimeout = 30_000;

                // Reader to read request lines & headers from client
                var reader = new StreamReader(clientStream, Encoding.ASCII, false, 8192, leaveOpen: true);

                // [NEW] Keep-alive loop — allows multiple HTTP requests to be handled over the same TCP connection
                bool keepAlive = true;
                while (keepAlive)
                {
                    // Read the first line of the HTTP request (e.g., "GET /index.html HTTP/1.1")
                    string? requestLine = await reader.ReadLineAsync().ConfigureAwait(false);
                    if (string.IsNullOrEmpty(requestLine))
                        break; // No request → connection is closed

                    // Read all HTTP headers
                    var headers = await ReadHeadersAsync(reader).ConfigureAwait(false);

                    // Increase total request count (affects statistics page only)
                    Interlocked.Increment(ref _totalRequests);

                    logger.Log($"{clientEndpoint} -> {requestLine}");
                    Console.WriteLine($"[>] {clientEndpoint} : {requestLine}");

                    // Serve internal proxy statistics page
                    if (requestLine.StartsWith("GET /proxy-stats", StringComparison.OrdinalIgnoreCase))
                    {
                        await SendStatsPageAsync(clientStream);
                        break;
                    }

                    // Alternative detection of statistics page (if user typed proxy-stats in Host)
                    if (requestLine.IndexOf("proxy-stats", StringComparison.OrdinalIgnoreCase) >= 0
                        || GetHeaderValue(headers, "Host")?.Equals("proxy-stats", StringComparison.OrdinalIgnoreCase) == true)
                    {
                        await SendStatsPageAsync(clientStream);
                        return;
                    }

                    // HTTPS tunneling (CONNECT method)
                    if (requestLine.StartsWith("CONNECT", StringComparison.OrdinalIgnoreCase))
                    {
                        await HandleConnectAsync(requestLine, clientStream, clientEndpoint).ConfigureAwait(false);
                    }
                    else
                    {
                        // Standard HTTP GET/POST/HEAD request handling
                        await HandleHttpRequestAsync(requestLine, headers, clientStream, reader, clientEndpoint)
                            .ConfigureAwait(false);
                    }

                    // Check if client requested persistent connection
                    string? connectionHeader = GetHeaderValue(headers, "Connection");
                    keepAlive = connectionHeader?.Equals("keep-alive", StringComparison.OrdinalIgnoreCase) ?? false;

                    if (!keepAlive)
                        break; // End keep-alive cycle
                }
            }
            catch (Exception ex)
            {
                logger.Log($"Error handling client {clientEndpoint}: {ex.Message}");
            }
        }

        // Client disconnected
        Interlocked.Decrement(ref _activeClients); 
    }

    // Reads all HTTP headers until an empty line is found
    private static async Task<(string[] names, string[] values)> ReadHeadersAsync(StreamReader reader)
    {
        var names = new List<string>();
        var values = new List<string>();

        string? line;
        // Empty line = end of headers
        while (!string.IsNullOrEmpty(line = await reader.ReadLineAsync().ConfigureAwait(false)))
        {
            int idx = line.IndexOf(':');
            if (idx > 0)
            {
                names.Add(line.Substring(0, idx).Trim());
                values.Add(line.Substring(idx + 1).Trim());
            }
        }

        return (names.ToArray(), values.ToArray());
    }

    // Handles normal HTTP requests (non-CONNECT)
    private async Task HandleHttpRequestAsync(string requestLine, (string[] names, string[] values) headers,
        NetworkStream clientStream, StreamReader clientReader, string clientEndpoint)
    {
        // Parse HTTP request line: METHOD URI VERSION
        string[] parts = requestLine.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 3) return;

        string method = parts[0];
        string uri = parts[1];
        string version = parts[2];

        // Determine Host
        string? host = GetHeaderValue(headers, "Host");
        if (string.IsNullOrEmpty(host))
        {
            // When absolute URI is provided (http://example.com/)
            if (uri.StartsWith("http://", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    var u = new Uri(uri);
                    host = u.Host + (u.IsDefaultPort ? "" : $":{u.Port}");
                }
                catch {}
            }
        }

        if (string.IsNullOrEmpty(host))
        {
            // Missing Host -> invalid request
            var bad = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(bad), 0, bad.Length).ConfigureAwait(false);
            return;
        }

        // Check blacklist
        string hostOnly = host.Split(':')[0];
        if (filter.IsBlocked(hostOnly))
        {
            var resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(resp), 0, resp.Length).ConfigureAwait(false);
            logger.Log($"Blocked {method} {uri} from {clientEndpoint}");
            Interlocked.Increment(ref _blockedRequests);
            return;
        }

        // Parse hostname and port
        string[] hp = host.Split(':', 2);
        string hostname = hp[0];
        int port = hp.Length > 1 && int.TryParse(hp[1], out int parsed) ? parsed : 80;

        // Normalize path for caching (removing absolute URL)
        string path = uri;
        if (uri.StartsWith("http://", StringComparison.OrdinalIgnoreCase) ||
            uri.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
        {
            try
            {
                var u = new Uri(uri);
                path = u.PathAndQuery;   // Extract only path + query
            }
            catch {}
        }

        // Construct a stable cache key independent of how browser formats request
        string cacheKey = $"{hostname}:{port}{path}";
        string? cachedEtag = null;
        byte[]? cachedResponse = null;

        // Try to retrieve cached content
        if (cacheKey != null && cache.TryGet(cacheKey, out cachedResponse, out cachedEtag))
        {
            logger.Log($"Cache entry found for {uri} with ETag={cachedEtag ?? "none"}");
            Interlocked.Increment(ref _cacheHits);
        }

        hp = host.Split(':', 2);
        hostname = hp[0];
        port = hp.Length > 1 && int.TryParse(hp[1], out int parsedPort) ? parsedPort : 80;

        try
        {
            using TcpClient server = new TcpClient();
            await server.ConnectAsync(hostname, port).ConfigureAwait(false);
            using NetworkStream serverStream = server.GetStream();

            // Normalize path again for safety
            path = uri;
            if (uri.StartsWith("http://", StringComparison.OrdinalIgnoreCase) ||
                uri.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    var u = new Uri(uri);
                    path = u.PathAndQuery;
                }
                catch {}
            }

            // Send first request line to upstream server
            string forwardRequestLine = $"{method} {path} {version}\r\n";
            await serverStream.WriteAsync(Encoding.ASCII.GetBytes(forwardRequestLine)).ConfigureAwait(false);

            // Forward headers except Proxy-Connection and rewrite Connection header
            for (int i = 0; i < headers.names.Length; i++)
            {
                string name = headers.names[i];
                string value = headers.values[i];

                if (string.Equals(name, "Proxy-Connection", StringComparison.OrdinalIgnoreCase))
                    continue;

                if (string.Equals(name, "Connection", StringComparison.OrdinalIgnoreCase))
                    value = "close"; // Avoid persistent connection server-side

                string headerLine = $"{name}: {value}\r\n";
                await serverStream.WriteAsync(Encoding.ASCII.GetBytes(headerLine)).ConfigureAwait(false);
            }

            // Send ETag header if cached data exists
            if (cachedEtag != null)
            {
                string ifNoneMatchHeader = $"If-None-Match: {cachedEtag}\r\n";
                await serverStream.WriteAsync(Encoding.ASCII.GetBytes(ifNoneMatchHeader)).ConfigureAwait(false);
            }

            // End headers
            await serverStream.WriteAsync(Encoding.ASCII.GetBytes("\r\n")).ConfigureAwait(false);

            // If request includes body, forward it ( POST)
            if (cachedEtag == null &&
                int.TryParse(GetHeaderValue(headers, "Content-Length"), out int contentLength) &&
                contentLength > 0)
            {
                char[] buffer = new char[8192];
                int remaining = contentLength;

                // Forward POST body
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

            // Read response from server
            using var ms = new MemoryStream();
            byte[] respBuffer = new byte[BufferSize];
            int r;

            while ((r = await serverStream.ReadAsync(respBuffer, 0, respBuffer.Length).ConfigureAwait(false)) > 0)
            {
                ms.Write(respBuffer, 0, r);
            }

            byte[] fullResponse = ms.ToArray();
            string responseText = Encoding.ASCII.GetString(fullResponse);

            // If server returns 304 Not Modified, send cached version to client
            if (cachedEtag != null && responseText.StartsWith("HTTP/1.1 304"))
            {
                await clientStream.WriteAsync(cachedResponse!, 0, cachedResponse!.Length).ConfigureAwait(false);
                logger.Log($"ETag cache HIT (304 Not Modified): {uri}");
                return;
            }

            // Forward server response to client
            await clientStream.WriteAsync(fullResponse, 0, fullResponse.Length).ConfigureAwait(false);

            // Save new ETag to cache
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
            catch {}
        }
    }

    // Retrieves header value by name (case insensitive)
    private static string? GetHeaderValue((string[] names, string[] values) headers, string key)
    {
        for (int i = 0; i < headers.names.Length; i++)
        {
            if (string.Equals(headers.names[i], key, StringComparison.OrdinalIgnoreCase))
                return headers.values[i];
        }
        return null;
    }

    // Handles HTTPS tunneling via CONNECT method
    private async Task HandleConnectAsync(string requestLine, NetworkStream clientStream, string clientEndpoint)
    {
        string[] parts = requestLine.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 2)
            return;

        string hostPort = parts[1];
        string[] hp = hostPort.Split(':', 2);
        string host = hp[0];
        int port = hp.Length > 1 && int.TryParse(hp[1], out int p) ? p : 443;

        // Block blacklisted hosts even for HTTPS
        if (filter.IsBlocked(host))
        {
            var resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
            byte[] respBytes = Encoding.ASCII.GetBytes(resp);
            await clientStream.WriteAsync(respBytes, 0, respBytes.Length).ConfigureAwait(false);

            logger.Log($"Blocked CONNECT to {host}:{port} from {clientEndpoint}");
            Interlocked.Increment(ref _blockedRequests);
            return;
        }

        TcpClient server = new TcpClient();
        try
        {
            // Connect to target HTTPS server
            await server.ConnectAsync(host, port).ConfigureAwait(false);

            // Notify browser that tunnel is established
            var ok = "HTTP/1.1 200 Connection established\r\n\r\n";
            byte[] okBytes = Encoding.ASCII.GetBytes(ok);
            await clientStream.WriteAsync(okBytes, 0, okBytes.Length).ConfigureAwait(false);

            using NetworkStream serverStream = server.GetStream();

            var cts = new CancellationTokenSource();

            // Start bidirectional data streaming (client <-> server)
            Task t1 = RelayStreamsAsync(clientStream, serverStream, cts.Token);
            Task t2 = RelayStreamsAsync(serverStream, clientStream, cts.Token);

            // Stop when one side disconnects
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
            catch {}
        }
        finally
        {
            server.Close();
        }
    }

    // Relays raw TCP data between two streams (used for HTTPS tunnels)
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
        catch (OperationCanceledException) {}
        catch (IOException) {}
        catch (Exception) {}
    }

    // Sends HTTP 429 response (Too Many Requests)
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
                    return h.Substring(idx + 1).Trim(); // Return raw ETag including quotes
            }
        }
        return null;
    }

    // Generates and sends HTML statistics page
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

        // Prepare HTTP response headers
        string header = $"HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {Encoding.UTF8.GetByteCount(html)}\r\nConnection: close\r\n\r\n";
        
        // Send headers + HTML content
        await stream.WriteAsync(Encoding.ASCII.GetBytes(header));
        await stream.WriteAsync(Encoding.UTF8.GetBytes(html));
    }
}
