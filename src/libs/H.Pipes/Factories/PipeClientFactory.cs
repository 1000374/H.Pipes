using System.IO.Pipes;
using H.Pipes.IO;

namespace H.Pipes.Factories;

/// <summary>
/// Internal usage
/// </summary>
public static class PipeClientFactory
{
    /// <summary>
    /// Internal usage
    /// </summary>
    public static PipeStreamWrapper Connect(
        string pipeName,
        string serverName,
        Func<string, string, NamedPipeClientStream>? func = null,
        CancellationToken cancellationToken = default)
    {
        var pipe = CreateAndConnect(pipeName, serverName, func, cancellationToken);
        return new PipeStreamWrapper(pipe);
    }

    /// <summary>
    /// Creates and connects a pipe using the synchronous .NET 4.0 API.
    /// </summary>
    public static NamedPipeClientStream CreateAndConnect(
        string pipeName,
        string serverName,
        Func<string, string, NamedPipeClientStream>? func = null,
        CancellationToken cancellationToken = default)
    {
        return CreateAndConnect(pipeName, serverName, func, Timeout.Infinite, cancellationToken);
    }

    /// <summary>
    /// Creates and connects a pipe with a synchronous timeout.
    /// </summary>
    public static NamedPipeClientStream CreateAndConnect(
        string pipeName,
        string serverName,
        Func<string, string, NamedPipeClientStream>? func,
        int timeout,
        CancellationToken cancellationToken = default)
    {
        var pipe = func != null
            ? func(pipeName, serverName)
#pragma warning disable CA2000
            : Create(pipeName, serverName);
#pragma warning restore CA2000

        try
        {
            using (cancellationToken.Register(pipe.Dispose))
            {
                pipe.Connect(timeout);
            }

            return pipe;
        }
        catch
        {
            pipe.Dispose();
            cancellationToken.ThrowIfCancellationRequested();
            throw;
        }
    }

    /// <summary>
    /// Internal usage
    /// </summary>
    public static NamedPipeClientStream Create(string pipeName, string serverName)
    {
        // A duplex pipe has a dedicated blocking reader while callers may write from
        // another thread. The overlapped handle is therefore required even though
        // this net40 implementation only exposes and invokes synchronous APIs.
        return new NamedPipeClientStream(
            serverName: serverName,
            pipeName: pipeName,
            direction: PipeDirection.InOut,
            options: PipeOptions.Asynchronous | PipeOptions.WriteThrough);
    }
}
