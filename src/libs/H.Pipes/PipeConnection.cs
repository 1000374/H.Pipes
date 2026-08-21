using System.IO.Pipes;
using H.Formatters;
using H.Pipes.Args;
using H.Pipes.IO;
using H.Pipes.Utilities;

namespace H.Pipes;

/// <summary>
/// Represents a raw byte connection between a named pipe client and server.
/// </summary>
public class PipeConnection : IPipeConnection
{
    #region Properties

    /// <summary>
    /// Gets the connection's pipe name.
    /// </summary>
    public string PipeName { get; }

    /// <summary>
    /// Gets the connection's server name. Only for client connections.
    /// </summary>
    public string ServerName { get; }

    /// <summary>
    /// Gets a value indicating whether the pipe is connected or not.
    /// </summary>
    public bool IsConnected => PipeStreamWrapper.IsConnected;

    /// <summary>
    /// <see langword="true"/> if started and not disposed.
    /// </summary>
    public bool IsStarted => ReadWorker != null;

    /// <summary>
    /// Raw pipe stream. You can cast it to <see cref="NamedPipeClientStream"/> or <see cref="NamedPipeServerStream"/>.
    /// </summary>
    public PipeStream PipeStream { get; }

    private PipeStreamWrapper PipeStreamWrapper { get; }
    private ThreadWorker? ReadWorker { get; set; }
    private int _isStopped;

    #endregion

    #region Events

    /// <summary>
    /// Invoked when the named pipe connection terminates.
    /// </summary>
    public event EventHandler<ConnectionEventArgs>? Disconnected;

    /// <summary>
    /// Invoked whenever a message is received from the other end of the pipe.
    /// </summary>
    public event EventHandler<ConnectionMessageEventArgs>? MessageReceived;

    /// <summary>
    /// Invoked when an exception is thrown during any read/write operation over the named pipe.
    /// </summary>
    public event EventHandler<ExceptionEventArgs>? ExceptionOccurred;

    /// <summary>
    /// Invokes <see cref="Disconnected"/>.
    /// </summary>
    protected virtual void OnDisconnected()
    {
        Disconnected?.Invoke(this, new ConnectionEventArgs(this));
    }

    /// <summary>
    /// Invokes <see cref="MessageReceived"/>.
    /// </summary>
    /// <param name="message"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    protected virtual void OnMessageReceived(byte[]? message, CancellationToken cancellationToken = default)
    {
        MessageReceived?.Invoke(this, new ConnectionMessageEventArgs(this, message));
    }

    /// <summary>
    /// Invokes <see cref="ExceptionOccurred"/>.
    /// </summary>
    /// <param name="exception"></param>
    protected virtual void OnExceptionOccurred(Exception exception)
    {
        ExceptionOccurred?.Invoke(this, new ExceptionEventArgs(exception));
    }

    #endregion

    #region Constructors

    /// <summary>
    /// Initializes a new instance of the <see cref="PipeConnection"/> class.
    /// </summary>
    /// <param name="stream"></param>
    /// <param name="pipeName"></param>
    /// <param name="serverName"></param>
    public PipeConnection(PipeStream stream, string pipeName, string serverName = "")
    {
        PipeName = pipeName;
        PipeStream = stream;
        PipeStreamWrapper = new PipeStreamWrapper(stream);
        ServerName = serverName;
    }

    #endregion

    #region Public methods

    /// <summary>
    /// Begins reading from and writing to the named pipe on a background thread.
    /// This method returns immediately.
    /// </summary>
    public void Start()
    {
        if (IsStarted)
        {
            throw new InvalidOperationException("Connection already started");
        }

        ReadWorker = new ThreadWorker(cancellationToken =>
        {
            if (!PipeStreamWrapper.CanRead)
            {
                return;
            }

            while (!cancellationToken.IsCancellationRequested && IsConnected)
            {
                try
                {
                    var bytes = PipeStreamWrapper.Read(cancellationToken);
                    if (bytes == null && !IsConnected)
                    {
                        break;
                    }

                    OnMessageReceived(bytes, cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    OnDisconnected();
                    throw;
                }
                catch (Exception exception)
                {
                    OnExceptionOccurred(exception);
                }
            }

            OnDisconnected();
        }, OnExceptionOccurred);
    }

    /// <summary>
    /// Writes the specified <paramref name="value"/> and waits other end reading.
    /// </summary>
    /// <param name="value"></param>
    /// <param name="cancellationToken"></param>
    public void Write(byte[] value, CancellationToken cancellationToken = default)
    {
        if (!IsConnected || !PipeStreamWrapper.CanWrite)
        {
            throw new InvalidOperationException("Client is not connected");
        }

        PipeStreamWrapper.Write(value, cancellationToken);
    }

    /// <summary>
    /// Dispose internal resources.
    /// </summary>
    public void Stop()
    {
        if (Interlocked.Exchange(ref _isStopped, 1) != 0)
        {
            return;
        }

        var readWorker = ReadWorker;
        ReadWorker = null;

        // Closing the stream is what releases a blocking synchronous Read on .NET 4.0.
        PipeStreamWrapper.Dispose();

        if (readWorker != null)
        {
            readWorker.Stop();
        }
    }

    /// <summary>
    /// Gets the user name of the client on the other end of the pipe.
    /// </summary>
    /// <returns>The user name of the client on the other end of the pipe.</returns>
    /// <exception cref="InvalidOperationException"><see cref="PipeStream"/> is not <see cref="NamedPipeServerStream"/>.</exception>
    /// <exception cref="InvalidOperationException">No pipe connections have been made yet.</exception>
    /// <exception cref="InvalidOperationException">The connected pipe has already disconnected.</exception>
    /// <exception cref="InvalidOperationException">The pipe handle has not been set.</exception>
    /// <exception cref="ObjectDisposedException">The pipe is closed.</exception>
    /// <exception cref="IOException">The pipe connection has been broken.</exception>
    /// <exception cref="IOException">The user name of the client is longer than 19 characters.</exception>
    public string GetImpersonationUserName()
    {
        if (PipeStream is not NamedPipeServerStream serverStream)
        {
            throw new InvalidOperationException($"{nameof(PipeStream)} is not {nameof(NamedPipeServerStream)}.");
        }

        return serverStream.GetImpersonationUserName();
    }

    #endregion

    #region IDisposable

    /// <summary>
    /// Dispose internal resources.
    /// </summary>
    public void Dispose()
    {
        Stop();

        GC.SuppressFinalize(this);
    }

    #endregion
}

/// <summary>
/// Represents a typed connection between a named pipe client and server.
/// </summary>
/// <typeparam name="T">Reference type to read/write from the named pipe.</typeparam>
public class PipeConnection<T> : PipeConnection, IPipeConnection<T>
{
    #region Properties

    /// <summary>
    /// Used formatter.
    /// </summary>
    public IFormatter Formatter { get; set; }

    #endregion

    #region Events

    /// <summary>
    /// Invoked when the named pipe connection terminates.
    /// </summary>
    public new event EventHandler<ConnectionEventArgs<T>>? Disconnected;

    /// <summary>
    /// Invoked whenever a message is received from the other end of the pipe.
    /// </summary>
    public new event EventHandler<ConnectionMessageEventArgs<T?>>? MessageReceived;

    /// <summary>
    /// Invoked when an exception is thrown during any read/write operation over the named pipe.
    /// </summary>
    public new event EventHandler<ConnectionExceptionEventArgs<T>>? ExceptionOccurred;

    /// <inheritdoc />
    protected override void OnDisconnected()
    {
        base.OnDisconnected();

        Disconnected?.Invoke(this, new ConnectionEventArgs<T>(this));
    }

    /// <inheritdoc />
    protected override void OnMessageReceived(byte[]? message, CancellationToken cancellationToken = default)
    {
        var obj = Formatter.Deserialize<T>(message);

        MessageReceived?.Invoke(this, new ConnectionMessageEventArgs<T?>(this, obj));

        base.OnMessageReceived(message, cancellationToken);
    }

    /// <inheritdoc />
    protected override void OnExceptionOccurred(Exception exception)
    {
        base.OnExceptionOccurred(exception);

        ExceptionOccurred?.Invoke(this, new ConnectionExceptionEventArgs<T>(this, exception));
    }

    #endregion

    #region Constructors

    internal PipeConnection(PipeStream stream, string pipeName, IFormatter formatter, string serverName = "") : base(stream, pipeName, serverName)
    {
        Formatter = formatter;
    }

    #endregion

    #region Public methods

    /// <summary>
    /// Writes the specified <paramref name="value"/> and waits other end reading.
    /// </summary>
    /// <param name="value"></param>
    /// <param name="cancellationToken"></param>
    public void Write(T value, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var bytes = Formatter.Serialize(value);

        Write(bytes, cancellationToken);
    }

    #endregion
}
