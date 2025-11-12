using System.Net.Sockets;
using System.Text;

namespace Proxy;

public class ProxyHandler(CacheManager cache, FilterManager filter, Logger logger, RateLimiter rateLimiter)
{
    private const int BufferSize = 8192;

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

                logger.Log($"{clientEndpoint} -> {requestLine}");
                Console.WriteLine($"[>] {clientEndpoint} : {requestLine}");

                if (requestLine.StartsWith("CONNECT", StringComparison.OrdinalIgnoreCase))
                {
                    await HandleConnectAsync(requestLine, clientStream, clientEndpoint).ConfigureAwait(false);
                }
                else
                {
                    await HandleHttpRequestAsync(requestLine, headers, clientStream, reader, clientEndpoint)
                        .ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                logger.Log($"Error handling client {clientEndpoint}: {ex.Message}");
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

    private async Task HandleHttpRequestAsync(string requestLine, (string[] names, string[] values) headers,
        NetworkStream clientStream, StreamReader clientReader, string clientEndpoint)
    {
        // Parse request line: "GET http://example.com/path HTTP/1.1" OR "GET /path HTTP/1.1"
        string[] parts = requestLine.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length < 3) return;

        string method = parts[0];
        string uri = parts[1]; // might be absolute URI or absolute path
        string version = parts[2];

        // Determine host: from Host header or from absolute URI
        string host = GetHeaderValue(headers, "Host");
        if (string.IsNullOrEmpty(host))
        {
            // if uri is absolute, extract host
            //GET http://example.com/index.html HTTP/1.1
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
            // cannot determine host -> bad request(header❌ uri❌)
            var bad = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(bad), 0, bad.Length).ConfigureAwait(false);
            return;
        }

        // check filtering
        string hostOnly = host.Split(':')[0];
        if (filter.IsBlocked(hostOnly))
        {
            var resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
            await clientStream.WriteAsync(Encoding.ASCII.GetBytes(resp), 0, resp.Length).ConfigureAwait(false);
            logger.Log($"Blocked {method} {uri} from {clientEndpoint}");
            return;
        }

        // check cache and get ETag if exists
        string? cacheKey = method.Equals("GET", StringComparison.OrdinalIgnoreCase) ? uri : null;
        string? cachedEtag = null;
        byte[]? cachedResponse = null;
        if (cacheKey != null && cache.TryGet(cacheKey, out cachedResponse, out cachedEtag))
        {
            logger.Log($"Cache entry found for {uri} with ETag={cachedEtag ?? "none"}");
        }

        // Prepare to forward request to destination server.
        // Resolve host and port
        string[] hp = host.Split(':', 2);
        string hostname = hp[0];
        int port = hp.Length > 1 && int.TryParse(hp[1], out int parsed) ? parsed : 80;

        try
        {
            using TcpClient server = new TcpClient();
            await server.ConnectAsync(hostname, port).ConfigureAwait(false);
            using NetworkStream serverStream = server.GetStream();

            // Create request to send to origin server.
            // If client sent absolute URI, need to convert to relative path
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
                }
            }

            // Rebuild request line with relative path
            string forwardRequestLine = $"{method} {path} {version}\r\n";
            await serverStream.WriteAsync(Encoding.ASCII.GetBytes(forwardRequestLine)).ConfigureAwait(false);

            // Forward headers: but ensure Host header exists and remove Proxy-Connection header
            for (int i = 0; i < headers.names.Length; i++)
            {
                string name = headers.names[i];
                string value = headers.values[i];

                if (string.Equals(name, "Proxy-Connection", StringComparison.OrdinalIgnoreCase))
                    continue;
                if (string.Equals(name, "Connection", StringComparison.OrdinalIgnoreCase))
                {
                    // replace Connection header to close to simplify
                    value = "close";
                }

                string headerLine = $"{name}: {value}\r\n";
                await serverStream.WriteAsync(Encoding.ASCII.GetBytes(headerLine)).ConfigureAwait(false);
            }

            // Send if-none-match with ETag to server
            if (cachedEtag != null)
            {
                string ifNoneMatch = $"If-None-Match: {cachedEtag}\r\n";
                await serverStream.WriteAsync(Encoding.ASCII.GetBytes(ifNoneMatch)).ConfigureAwait(false);
                logger.Log($"Sent If-None-Match for {uri}: {cachedEtag}");
            }
            
            // End headers
            await serverStream.WriteAsync(Encoding.ASCII.GetBytes("\r\n")).ConfigureAwait(false);

            // If there is a body (e.g., POST), read from client and forward.
            // Check Content-Length
            if (int.TryParse(GetHeaderValue(headers, "Content-Length"), out int contentLength) && contentLength > 0)
            {
                char[] buffer = new char[8192];
                int remaining = contentLength;
                var sw = new StreamWriter(serverStream, Encoding.ASCII, 8192, leaveOpen: true) { AutoFlush = true };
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

            // Read response from server and forward to client. We'll buffer the response to optionally cache.
            using var ms = new MemoryStream();
            byte[] respBuffer = new byte[BufferSize];
            // Read from serverStream until server closes or timeout
            int r;
            while ((r = await serverStream.ReadAsync(respBuffer, 0, respBuffer.Length).ConfigureAwait(false)) > 0)
            {
                ms.Write(respBuffer, 0, r);
            }

            byte[] fullResponse = ms.ToArray();
            string responseText = Encoding.ASCII.GetString(fullResponse);
            
            // Cache content have not changed
            if (responseText.StartsWith("HTTP/1.1 304"))
            {
                
                await clientStream.WriteAsync(cachedResponse!, 0, cachedResponse!.Length).ConfigureAwait(false);
                logger.Log($"ETag cache HIT (304 Not Modified): {uri}");
                return;
            }
            // Sending a response from server to client
            await clientStream.WriteAsync(fullResponse, 0, fullResponse.Length).ConfigureAwait(false);
            
            // Add to Cache
            string? newEtag = ExtractETag(responseText);
            if (cacheKey != null)
            {
                cache.Add(cacheKey, fullResponse, newEtag);
                logger.Log($"Cached {uri} with ETag={newEtag ?? "none"}");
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
        // Example requestLine: "CONNECT www.google.com:443 HTTP/1.1"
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
            return;
        }

        TcpClient server = new TcpClient();
        try
        {
            await server.ConnectAsync(host, port).ConfigureAwait(false);
            // Send 200 back to client
            var ok = "HTTP/1.1 200 Connection established\r\n\r\n";
            byte[] okBytes = Encoding.ASCII.GetBytes(ok);
            await clientStream.WriteAsync(okBytes, 0, okBytes.Length).ConfigureAwait(false);

            using NetworkStream serverStream = server.GetStream();

            // Start bidirectional copy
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
        var lines = httpResponse.Split("\r\n");
        foreach (var line in lines)
        {
            if (line.StartsWith("ETag:", StringComparison.OrdinalIgnoreCase))
                return line.Substring(5).Trim();
        }
        return null;
    }
}