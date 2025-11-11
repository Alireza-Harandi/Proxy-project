namespace Proxxy;

public class Logger
{
    private readonly string _filePath;
    private readonly object _lock = new();

    public Logger(string filePath = "proxy.log")
    {
        if (string.IsNullOrEmpty(filePath))
            filePath = "proxy.log";
        _filePath = filePath;
    }

    public void Log(string message)
    {
        string line = $"{DateTime.Now:yyyy-MM-dd HH:mm:ss} {message}";
        lock (_lock)
        {
            try
            {
                File.AppendAllText(_filePath, line + Environment.NewLine);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[!] Logger error: could not write to log file '{_filePath}'. Reason: {ex.Message}");
            }
        }

        Console.WriteLine(line);
    }
}