namespace H.Pipes.Bidirectional;

/// <summary>
/// Optional logger used by the bidirectional client and server.
/// </summary>
public interface IRpcLogger
{
    void Debug(string message);
    void Info(string message);
    void Error(string message, Exception exception);
}
