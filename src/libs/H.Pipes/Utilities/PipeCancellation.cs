using System.IO.Pipes;

namespace H.Pipes.Utilities;

/// <summary>
/// Cancellation helpers for blocking named-pipe operations on .NET Framework 4.0.
/// </summary>
internal static class PipeCancellation
{
    public static CancellationTokenRegistration RegisterWaitForConnection(
        string pipeName,
        NamedPipeServerStream serverStream,
        CancellationToken cancellationToken)
    {
        return cancellationToken.Register(() =>
        {
            try
            {
                using var client = new NamedPipeClientStream(
                    ".",
                    pipeName,
                    PipeDirection.InOut,
                    PipeOptions.None);
                client.Connect(100);
            }
            catch (IOException)
            {
            }
            catch (TimeoutException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
            finally
            {
                serverStream.Dispose();
            }
        });
    }
}
