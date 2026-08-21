using H.Pipes.Args;

namespace H.Pipes.Extensions;

/// <summary>
/// Common client/server extensions
/// </summary>
public static class ConnectionExtensions
{
    /// <summary>
    /// Waits for the next message asynchronously <br/>
    /// Returns ConnectionMessageEventArgs if message was received <br/>
    /// Throws <see cref="OperationCanceledException"/> if method was canceled <br/>
    /// </summary>
    /// <param name="connection"></param>
    /// <param name="func"></param>
    /// <param name="cancellationToken"></param>
    /// <exception cref="OperationCanceledException"></exception>
    /// <returns></returns>
#if NET6_0_OR_GREATER
    [System.Diagnostics.CodeAnalysis.RequiresUnreferencedCode("This method uses reflection and may not work properly with trimming")]
#endif
    public static async Task<ConnectionMessageEventArgs<T>> WaitMessageAsync<T>(this IPipeConnection<T> connection, Func<CancellationToken, Task>? func = null, CancellationToken cancellationToken = default)
    {
        if (func == null)
        {
            return await connection.WaitEventAsync<ConnectionMessageEventArgs<T>>(
                nameof(connection.MessageReceived),
                cancellationToken).ConfigureAwait(false);
        }

        return await connection.WaitEventAsync<ConnectionMessageEventArgs<T>>(
            func,
            nameof(connection.MessageReceived),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Waits for the next message asynchronously with specified timeout <br/>
    /// Returns DataEventArgs if message was received <br/>
    /// Throws <see cref="OperationCanceledException"/> if method was canceled <br/>
    /// </summary>
    /// <param name="connection"></param>
    /// <param name="timeout"></param>
    /// <param name="func"></param>
    /// <exception cref="OperationCanceledException"></exception>
    /// <returns></returns>
#if NET6_0_OR_GREATER
    [System.Diagnostics.CodeAnalysis.RequiresUnreferencedCode("This method uses reflection and may not work properly with trimming")]
#endif
    public static async Task<ConnectionMessageEventArgs<T>> WaitMessageAsync<T>(this IPipeConnection<T> connection, TimeSpan timeout, Func<CancellationToken, Task>? func = null)
    {
        using var tokenSource = new CancellationTokenSource();
        using var timer = new Timer(
            state => ((CancellationTokenSource)state!).Cancel(),
            tokenSource,
            (int)timeout.TotalMilliseconds,
            Timeout.Infinite);

        return await connection.WaitMessageAsync(func, tokenSource.Token).ConfigureAwait(false);
    }
}
