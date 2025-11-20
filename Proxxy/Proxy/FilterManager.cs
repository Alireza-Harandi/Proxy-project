namespace Proxy;

public class FilterManager
{
    private readonly HashSet<string> _blacklist = new(StringComparer.OrdinalIgnoreCase);
    
    public FilterManager(string filePath = "blacklist.txt")
    {
        if (string.IsNullOrEmpty(filePath))
            filePath = "blacklist.txt";

        if (!File.Exists(filePath))
        {
            try
            {
                File.WriteAllText(filePath, "# Add domains to block, one per line.\n");
                Console.WriteLine($"[Info] '{filePath}' not found — created new file.");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Error] Could not create '{filePath}': {ex.Message}");
                return;
            }
        }
        
        foreach (var line in File.ReadAllLines(filePath))
        {
            var t = line.Trim();
            if (string.IsNullOrEmpty(t)) continue;
            if (t.StartsWith("#")) continue;
            _blacklist.Add(t);
        }
    }
    
    public bool IsBlocked(string hostname)
    {
        if (string.IsNullOrEmpty(hostname)) return false;
        // check domain
        if (_blacklist.Contains(hostname)) return true;
        // check subdomains
        foreach (var b in _blacklist)
        {
            if (hostname.EndsWith("." + b, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }
}