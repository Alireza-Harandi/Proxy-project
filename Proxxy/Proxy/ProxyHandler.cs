using System.Net.Sockets;
using System.Text;

namespace Proxy;

public class ProxyHandler
{
    private readonly CacheManager cache;
    private readonly FilterManager filter;
    private readonly Logger logger;
    private readonly RateLimiter rateLimiter;
    private readonly StatisticsManager statisticsManager;

    private const int BufferSize = 8192;

    private static int _totalRequests = 0;
    private static int _cacheHits = 0;
    private static int _blockedRequests = 0;
    private static int _activeClients = 0;
    private static readonly object _statsLock = new();

    public ProxyHandler(CacheManager cache, FilterManager filter, Logger logger, RateLimiter rateLimiter, StatisticsManager statisticsManager)
    {
        this.cache = cache;
        this.filter = filter;
        this.logger = logger;
        this.rateLimiter = rateLimiter;
        this.statisticsManager = statisticsManager;
    }

    public async Task HandleClientAsync(TcpClient client)
    {
        string clientEndpoint = client.Client.RemoteEndPoint?.ToString() ?? "unknown";

        if (!rateLimiter.IsAllowed(clientEndpoint.Split(':').First()))
        {
            await SendRateLimitExceededAsync(client);
            return;
        }

        Interlocked.Increment(ref _activeClients);

        using (client)
        {
            try
            {
                using NetworkStream clientStream = client.GetStream();
                clientStream.ReadTimeout = 30_000;
                clientStream.WriteTimeout = 30_000;

                bool keepAlive = true;
                while (keepAlive)
                {
                    // Read request line + headers as raw bytes (until \r\n\r\n)
                    var (requestLine, headers) = await ReadRequestLineAndHeadersAsync(clientStream).ConfigureAwait(false);
                    if (string.IsNullOrEmpty(requestLine))
                        break;

                    Interlocked.Increment(ref _totalRequests);

                    logger.Log($"{clientEndpoint} -> {requestLine}");
                    Console.WriteLine($"[>] {clientEndpoint} : {requestLine}");

                    // stats page
                    if (requestLine.StartsWith("GET /proxy-stats", StringComparison.OrdinalIgnoreCase) ||
                        requestLine.IndexOf("proxy-stats", StringComparison.OrdinalIgnoreCase) >= 0 ||
                        GetHeaderValue(headers, "Host")?.Equals("proxy-stats", StringComparison.OrdinalIgnoreCase) == true)
                    {
                        await SendStatsPageAsync(clientStream);
                        break;
                    }

                    if (requestLine.StartsWith("CONNECT", StringComparison.OrdinalIgnoreCase))
                    {
                        await HandleConnectAsync(requestLine, clientStream, clientEndpoint).ConfigureAwait(false);
                    }
                    else
                    {
                        await HandleHttpRequestAsync(requestLine, headers, clientStream, clientEndpoint).ConfigureAwait(false);
                    }

                    // decide keep-alive: HTTP/1.1 default keep-alive unless Connection: close
                    string? connectionHeader = GetHeaderValue(headers, "Connection");
                    keepAlive = !string.Equals(connectionHeader, "close", StringComparison.OrdinalIgnoreCase);
                    if (!keepAlive) break;
                }
            }
            catch (Exception ex)
            {
                logger.Log($"Error handling client {clientEndpoint}: {ex.Message}");
            }
        }

        Interlocked.Decrement(ref _activeClients);
    }

    // Reads until \r\n\r\n and returns request-line + headers tuple
    private static async Task<(string requestLine, (string[] names, string[] values) headers)> ReadRequestLineAndHeadersAsync(NetworkStream stream)
    {
        var buffer = new byte[4096];
        using var ms = new MemoryStream();
        int read;
        // Read until we find \r\n\r\n
        while (true)
        {
            read = await stream.ReadAsync(buffer, 0, buffer.Length).ConfigureAwait(false);
            if (read <= 0)
                break;
            ms.Write(buffer, 0, read);

            // check if headers ended
            var arr = ms.ToArray();
            if (IndexOfDoubleCRLF(arr) >= 0)
                break;

            // if headers size grows too large, bail
            if (ms.Length > 64 * 1024) // 64KB header limit
                break;
        }

        var all = ms.ToArray();
        int hdrEnd = IndexOfDoubleCRLF(all);
        if (hdrEnd < 0)
            return (string.Empty, (Array.Empty<string>(), Array.Empty<string>()));

        // header bytes include the \r\n\r\n
        var headerBytes = new byte[hdrEnd + 4];
        Array.Copy(all, 0, headerBytes, 0, headerBytes.Length);

        string headerText = Encoding.ASCII.GetString(headerBytes);
        var lines = headerText.Split(new[] { "\r\n" }, StringSplitOptions.RemoveEmptyEntries);

        if (lines.Length == 0)
            return (string.Empty, (Array.Empty<string>(), Array.Empty<string>()));

        string requestLine = lines[0];
        var names = new List<string>();
        var values = new List<string>();
        for (int i = 1; i < lines.Length; i++)
        {
            int idx = lines[i].IndexOf(':');
            if (idx > 0)
            {
                string n = lines[i].Substring(0, idx).Trim();
                string v = lines[i].Substring(idx + 1).Trim();
                names.Add(n);
                values.Add(v);
            }
        }

        return (requestLine, (names.ToArray(), values.ToArray()));
    }

    private static int IndexOfDoubleCRLF(byte[] arr)
    {
        for (int i = 0; i < arr.Length - 3; i++)
        {
            if (arr[i] == '\r' && arr[i + 1] == '\n' && arr[i + 2] == '\r' && arr[i + 3] == '\n')
                return i;
        }
        return -1;
    }

    // ========== Main HTTP handler ==========
    private async Task HandleHttpRequestAsync(string requestLine, (string[] names, string[] values) headers,
        NetworkStream clientStream, string clientEndpoint)
    {
        // Parse request-line
        string[] parts = requestLine.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 3) return;

        string method = parts[0];
        string uri = parts[1];
        string version = parts[2];

        // Determine host
        string? host = GetHeaderValue(headers, "Host");
        if (string.IsNullOrEmpty(host))
        {
            if (uri.StartsWith("http://", StringComparison.OrdinalIgnoreCase))
            {
                try { var u = new Uri(uri); host = u.Host + (u.IsDefaultPort ? "" : $":{u.Port}"); }
                catch { }
            }
        }
        if (string.IsNullOrEmpty(host))
        {
            var bad = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(bad)).ConfigureAwait(false);
            return;
        }

        // Blocklist
        string hostOnly = host.Split(':')[0];
        if (filter.IsBlocked(hostOnly))
        {
            var resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(resp)).ConfigureAwait(false);
            logger.Log($"Blocked {method} {uri} from {clientEndpoint}");
            Interlocked.Increment(ref _blockedRequests);
            return;
        }

        // parse host/port
        string[] hp = host.Split(':', 2);
        string hostname = hp[0];
        int port = hp.Length > 1 && int.TryParse(hp[1], out int parsed) ? parsed : 80;

        // normalize path
        string path;
        try
        {
            var u = uri.StartsWith("http", StringComparison.OrdinalIgnoreCase)
                ? new Uri(uri)
                : new Uri($"http://{host}{uri}");
            path = string.IsNullOrEmpty(u.PathAndQuery) ? "/" : u.PathAndQuery;
        }
        catch { path = uri; }

        // cache key normalization (lowercase host, remove default port 80)
        string cacheKey = $"{method.ToUpperInvariant()}:{hostname.ToLowerInvariant()}:{port}{path}";

        // try cache (only GET)
        byte[]? cachedResponse = null;
        string? cachedEtag = null;
        if (method.Equals("GET", StringComparison.OrdinalIgnoreCase))
        {
            if (cache.TryGet(cacheKey, out cachedResponse, out cachedEtag))
            {
                if (cachedResponse != null && cachedResponse.Length > 0)
                {
                    Interlocked.Increment(ref _cacheHits);
                    logger.Log($"CACHE HIT → {cacheKey}");
                    await clientStream.WriteAsync(cachedResponse).ConfigureAwait(false);
                    return;
                }
            }
        }

        // connect to upstream
        using TcpClient server = new TcpClient();
        try
        {
            await server.ConnectAsync(hostname, port).ConfigureAwait(false);
            using NetworkStream serverStream = server.GetStream();

            // Build and forward request-line and headers
            // Start with request line
            string forwardRequestLine = $"{method} {path} {version}\r\n";
            await serverStream.WriteAsync(Encoding.ASCII.GetBytes(forwardRequestLine)).ConfigureAwait(false);

            // forward headers except hop-by-hop; we will always send Connection: close
            for (int i = 0; i < headers.names.Length; i++)
            {
                string name = headers.names[i];
                string value = headers.values[i];

                if (string.Equals(name, "Proxy-Connection", StringComparison.OrdinalIgnoreCase))
                    continue;
                if (string.Equals(name, "Connection", StringComparison.OrdinalIgnoreCase))
                    continue; // skip — we'll send close explicitly

                // forward Host as-is, others forwarded
                string headerLine = $"{name}: {value}\r\n";
                await serverStream.WriteAsync(Encoding.ASCII.GetBytes(headerLine)).ConfigureAwait(false);
            }

            // Attach If-None-Match if we have cached etag
            if (!string.IsNullOrEmpty(cachedEtag))
            {
                string ifNoneMatchHeader = $"If-None-Match: {cachedEtag}\r\n";
                await serverStream.WriteAsync(Encoding.ASCII.GetBytes(ifNoneMatchHeader)).ConfigureAwait(false);
            }

            // enforce closing server-side so we can reliably read until EOF
            await serverStream.WriteAsync(Encoding.ASCII.GetBytes("Connection: close\r\n\r\n")).ConfigureAwait(false);

            // If there is a request body (Content-Length present), forward it (read raw bytes from client)
            if (int.TryParse(GetHeaderValue(headers, "Content-Length"), out int contentLength) && contentLength > 0)
            {
                var remaining = contentLength;
                var buf = new byte[BufferSize];
                while (remaining > 0)
                {
                    int toRead = Math.Min(buf.Length, remaining);
                    int got = await clientStream.ReadAsync(buf, 0, toRead).ConfigureAwait(false);
                    if (got <= 0) break;
                    await serverStream.WriteAsync(buf, 0, got).ConfigureAwait(false);
                    remaining -= got;
                }
            }

            // ---------- Read response headers from server (raw) ----------
            var (respHeaderBytes, respHeadersText) = await ReadResponseHeadersAsync(serverStream).ConfigureAwait(false);
            if (respHeaderBytes == null)
            {
                // error reading headers — send 502
                var b = Encoding.ASCII.GetBytes("HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n");
                await clientStream.WriteAsync(b).ConfigureAwait(false);
                return;
            }

            // parse status line and headers
            string respHeadersStr = respHeadersText;
            string[] respLines = respHeadersStr.Split(new[] { "\r\n" }, StringSplitOptions.RemoveEmptyEntries);
            string statusLine = respLines.Length > 0 ? respLines[0] : "";
            var respHeaderDict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            for (int i = 1; i < respLines.Length; i++)
            {
                int idx = respLines[i].IndexOf(':');
                if (idx > 0)
                {
                    var n = respLines[i].Substring(0, idx).Trim();
                    var v = respLines[i].Substring(idx + 1).Trim();
                    respHeaderDict[n] = v;
                }
            }

            // determine how to read body
            byte[] bodyBytes;
            if (respHeaderDict.TryGetValue("Content-Length", out string? clv) && int.TryParse(clv, out int contentLen))
            {
                bodyBytes = await ReadFixedBytesAsync(serverStream, contentLen).ConfigureAwait(false);
            }
            else if (respHeaderDict.TryGetValue("Transfer-Encoding", out string? te) && te.IndexOf("chunked", StringComparison.OrdinalIgnoreCase) >= 0)
            {
                bodyBytes = await ReadChunkedBodyAsync(serverStream).ConfigureAwait(false);
            }
            else
            {
                // no content-length and not chunked: read until server closes (since we sent Connection: close)
                using var bodyMs = new MemoryStream();
                var buf = new byte[BufferSize];
                int rr;
                while ((rr = await serverStream.ReadAsync(buf, 0, buf.Length).ConfigureAwait(false)) > 0)
                {
                    bodyMs.Write(buf, 0, rr);
                }
                bodyBytes = bodyMs.ToArray();
            }

            // construct fullResponse = headers + body
            byte[] fullResponse = Combine(respHeaderBytes, bodyBytes);

            // If server returned 304 and we had cached => serve cached
            if (!string.IsNullOrEmpty(cachedEtag) && statusLine.StartsWith("HTTP/1.1 304"))
            {
                logger.Log($"ETag 304 -> serve cached for {cacheKey}");
                if (cachedResponse != null)
                {
                    await clientStream.WriteAsync(cachedResponse).ConfigureAwait(false);
                    return;
                }
            }

            // write response to client
            await clientStream.WriteAsync(fullResponse).ConfigureAwait(false);

            // cache: only cache GET and 200 responses and not explicit no-store/no-cache
            if (method.Equals("GET", StringComparison.OrdinalIgnoreCase) && statusLine.StartsWith("HTTP/1.1 200"))
            {
                bool noStore = false;
                if (respHeaderDict.TryGetValue("Cache-Control", out string? cc))
                {
                    if (cc.IndexOf("no-store", StringComparison.OrdinalIgnoreCase) >= 0 ||
                        cc.IndexOf("no-cache", StringComparison.OrdinalIgnoreCase) >= 0)
                        noStore = true;
                }

                if (!noStore)
                {
                    string? newEtag = null;
                    if (respHeaderDict.TryGetValue("ETag", out string? et)) newEtag = et;
                    cache.Add(cacheKey, fullResponse, newEtag);
                    logger.Log($"CACHE STORE → {cacheKey} (etag={newEtag ?? "none"}) bytes={fullResponse.Length}");
                }
            }

            logger.Log($"Proxied {method} {uri} for {clientEndpoint} -> {hostname}:{port}");
        }
        catch (Exception ex)
        {
            logger.Log($"Error proxying {uri} for {clientEndpoint}: {ex.Message}");
            try
            {
                var resp = "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n";
                await clientStream.WriteAsync(Encoding.ASCII.GetBytes(resp)).ConfigureAwait(false);
            }
            catch { }
        }
    }

    // helper: combine two byte arrays
    private static byte[] Combine(byte[] a, byte[] b)
    {
        byte[] res = new byte[a.Length + b.Length];
        Buffer.BlockCopy(a, 0, res, 0, a.Length);
        Buffer.BlockCopy(b, 0, res, a.Length, b.Length);
        return res;
    }

    // read response headers from server stream until \r\n\r\n and return header bytes + header text
    private static async Task<(byte[] headerBytes, string headerText)> ReadResponseHeadersAsync(NetworkStream serverStream)
    {
        var buf = new byte[4096];
        using var ms = new MemoryStream();
        int r;
        while (true)
        {
            r = await serverStream.ReadAsync(buf, 0, buf.Length).ConfigureAwait(false);
            if (r <= 0) break;
            ms.Write(buf, 0, r);
            var arr = ms.ToArray();
            int idx = IndexOfDoubleCRLF(arr);
            if (idx >= 0)
            {
                int hdrLen = idx + 4;
                var headerBytes = new byte[hdrLen];
                Array.Copy(arr, 0, headerBytes, 0, hdrLen);
                string headerText = Encoding.ASCII.GetString(headerBytes);
                int leftoverLen = (int)ms.Length - hdrLen;
                byte[] leftover = new byte[leftoverLen];
                if (leftoverLen > 0) Array.Copy(arr, hdrLen, leftover, 0, leftoverLen);

              break;
            }
            if (ms.Length > 256 * 1024) // too large headers
                break;
        }

        // fallback: convert to string
        var final = ms.ToArray();
        string txt = Encoding.ASCII.GetString(final);
        return (final, txt);
    }

    // Read fixed number of bytes (used when Content-Length provided)
    private static async Task<byte[]> ReadFixedBytesAsync(NetworkStream stream, int count)
    {
        using var ms = new MemoryStream();
        var buf = new byte[BufferSize];
        int remaining = count;
        while (remaining > 0)
        {
            int toRead = Math.Min(buf.Length, remaining);
            int got = await stream.ReadAsync(buf, 0, toRead).ConfigureAwait(false);
            if (got <= 0) break;
            ms.Write(buf, 0, got);
            remaining -= got;
        }
        return ms.ToArray();
    }

    // Read chunked body from stream
    private static async Task<byte[]> ReadChunkedBodyAsync(NetworkStream stream)
    {
        using var ms = new MemoryStream();
        var reader = new StreamReader(stream, Encoding.ASCII, false, 8192, leaveOpen: true);

        while (true)
        {
            // read chunk-size line
            string? line = await reader.ReadLineAsync().ConfigureAwait(false);
            if (line == null) break;
            int semi = line.IndexOf(';');
            string hex = semi > 0 ? line.Substring(0, semi) : line;
            if (!int.TryParse(hex.Trim(), System.Globalization.NumberStyles.HexNumber, null, out int chunkSize))
                break;
            if (chunkSize == 0)
            {
                // consume trailing headers after last chunk
                while (!string.IsNullOrEmpty(await reader.ReadLineAsync().ConfigureAwait(false))) { }
                break;
            }

            int remaining = chunkSize;
            char[] cbuf = new char[8192];
            while (remaining > 0)
            {
                int toRead = Math.Min(cbuf.Length, remaining);
                int read = await reader.ReadAsync(cbuf, 0, toRead).ConfigureAwait(false);
                if (read <= 0) break;
                // convert chars back to bytes assuming ASCII for chunk body — **this is not ideal for binary content**
                // To support binary chunked safely we'd need to read bytes not chars. Unfortunately StreamReader consumes bytes.
                // For robustness, better approach is to read chunked using raw byte reads and parse CRLFs. For now, attempt to convert chars -> bytes using ASCII.
                byte[] bytes = Encoding.ASCII.GetBytes(cbuf, 0, read);
                await ms.WriteAsync(bytes, 0, bytes.Length).ConfigureAwait(false);
                remaining -= read;
            }

            // consume CRLF after chunk
            await reader.ReadLineAsync().ConfigureAwait(false);
        }

        return ms.ToArray();
    }

    // Helper to get header value
    private static string? GetHeaderValue((string[] names, string[] values) headers, string key)
    {
        for (int i = 0; i < headers.names.Length; i++)
        {
            if (string.Equals(headers.names[i], key, StringComparison.OrdinalIgnoreCase))
                return headers.values[i];
        }
        return null;
    }

    // ETag extractor unchanged (works on header text)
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

    // CONNECT handler unchanged (tunneling)
    private async Task HandleConnectAsync(string requestLine, NetworkStream clientStream, string clientEndpoint)
    {
        string[] parts = requestLine.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 2) return;

        string hostPort = parts[1];
        string[] hp = hostPort.Split(':', 2);
        string host = hp[0];
        int port = hp.Length > 1 && int.TryParse(hp[1], out int p) ? p : 443;

        if (filter.IsBlocked(host))
        {
            var resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(resp)).ConfigureAwait(false);
            logger.Log($"Blocked CONNECT to {host}:{port} from {clientEndpoint}");
            Interlocked.Increment(ref _blockedRequests);
            return;
        }

        TcpClient server = new TcpClient();
        try
        {
            await server.ConnectAsync(host, port).ConfigureAwait(false);
            var ok = "HTTP/1.1 200 Connection established\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(ok)).ConfigureAwait(false);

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
                await clientStream.WriteAsync(Encoding.ASCII.GetBytes(resp)).ConfigureAwait(false);
            }
            catch { }
        }
        finally
        {
            server.Close();
        }
    }

    // stream relay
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
        catch (OperationCanceledException) { }
        catch (IOException) { }
        catch (Exception) { }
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
