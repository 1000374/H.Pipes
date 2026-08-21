using System.IO.Pipes;

namespace H.Pipes.Factories;

/// <summary>
/// Internal usage
/// </summary>
public static class PipeServerFactory
{
    /// <summary>
    /// Creates new <see cref="NamedPipeServerStream"/> and waits any connection
    /// </summary>
    /// <param name="pipeName"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public static NamedPipeServerStream CreateAndWait(string pipeName, CancellationToken cancellationToken = default)
    {
        var pipe = Create(pipeName);

        try
        {
            using (PipeCancellation.RegisterWaitForConnection(pipeName, pipe, cancellationToken))
            {
                pipe.WaitForConnection();
            }
            cancellationToken.ThrowIfCancellationRequested();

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
    /// Creates new <see cref="NamedPipeServerStream"/>
    /// </summary>
    /// <param name="pipeName"></param>
    /// <returns></returns>
    public static NamedPipeServerStream Create(string pipeName)
    {
        // A duplex pipe has a dedicated blocking reader while callers may write from
        // another thread. The overlapped handle is therefore required even though
        // this net40 implementation only exposes and invokes synchronous APIs.
        return new NamedPipeServerStream(
            pipeName: pipeName,
            direction: PipeDirection.InOut,
            maxNumberOfServerInstances: 1,
            transmissionMode: PipeTransmissionMode.Byte,
            options: PipeOptions.Asynchronous | PipeOptions.WriteThrough,
            inBufferSize: 0,
            outBufferSize: 0);
    }
}
