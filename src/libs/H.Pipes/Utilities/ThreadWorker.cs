namespace H.Pipes.Utilities;

/// <summary>
/// Runs blocking work on a dedicated background thread and supports cancellation.
/// </summary>
internal sealed class ThreadWorker : IDisposable
{
    private int _isStopped;

    private static readonly TimeSpan StopWaitTimeout = TimeSpan.FromMilliseconds(100);

    public bool IsRunning => Thread.IsAlive;

    private Thread Thread { get; }
    private CancellationTokenSource CancellationTokenSource { get; } = new();

    public ThreadWorker(Action<CancellationToken> action, Action<Exception>? exceptionAction = null)
    {
        Thread = new Thread(() =>
        {
            try
            {
                action(CancellationTokenSource.Token);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception exception)
            {
                exceptionAction?.Invoke(exception);
            }
            finally
            {
                CancellationTokenSource.Dispose();
            }
        })
        {
            IsBackground = true,
        };
        Thread.Start();
    }

    public void Stop()
    {
        if (Interlocked.Exchange(ref _isStopped, 1) != 0)
        {
            return;
        }

        try
        {
            CancellationTokenSource.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The worker has already completed and released its cancellation source.
        }

        // Stop can be requested by an event raised on the worker itself.
        if (System.Threading.Thread.CurrentThread == Thread)
        {
            return;
        }

        // Never wait indefinitely here. Event handlers can synchronously marshal to
        // the caller's UI thread, and an unbounded Join would deadlock that UI thread.
        Thread.Join(StopWaitTimeout);
    }

    public void Dispose()
    {
        Stop();
    }
}
