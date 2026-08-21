using System.IO.Pipes;
using System.Text;
using H.Formatters;
using H.Pipes.Args;
using H.Pipes.Factories;

namespace H.Pipes;

/// <summary>
/// Wraps a <see cref="NamedPipeClientStream"/>.
/// </summary>
public class PipeClient : IPipeClient
{
    #region Fields

    private volatile bool _isConnecting;

    #endregion

    #region Properties

    /// <inheritdoc/>
    public bool AutoReconnect { get; set; } = true;

    /// <inheritdoc/>
    public TimeSpan ReconnectionInterval { get; }

    /// <inheritdoc/>
    public bool IsConnected => Connection != null;

    /// <inheritdoc/>
    public bool IsConnecting
    {
        get => _isConnecting;
        private set => _isConnecting = value;
    }

    /// <inheritdoc/>
    public Func<string, string, NamedPipeClientStream>? CreatePipeStreamFunc { get; set; }

    /// <summary>
    /// If set, used instead of CreatePipeStreamFunc for connections.
    /// </summary>
    public Func<string, string, NamedPipeClientStream>? CreatePipeStreamForConnectionFunc { get; set; }

    /// <inheritdoc/>
    public string PipeName { get; }

    /// <inheritdoc/>
    public string ServerName { get; }

    /// <inheritdoc/>
    public PipeConnection? Connection { get; private set; }

    private System.Timers.Timer ReconnectionTimer { get; }

    #endregion

    #region Events

    /// <summary>
    /// Invoked whenever a message is received from the server.
    /// </summary>
    public event EventHandler<ConnectionMessageEventArgs>? MessageReceived;

    /// <summary>
    /// Invoked when the client disconnects from the server (e.g., the pipe is closed or broken).
    /// </summary>
    public event EventHandler<ConnectionEventArgs>? Disconnected;

    /// <summary>
    /// Invoked after each the client connect to the server (include reconnects).
    /// </summary>
    public event EventHandler<ConnectionEventArgs>? Connected;

    /// <summary>
    /// Invoked whenever an exception is thrown during a read or write operation on the named pipe.
    /// </summary>
    public event EventHandler<ExceptionEventArgs>? ExceptionOccurred;

    /// <summary>
    /// Invokes <see cref="MessageReceived"/>.
    /// </summary>
    /// <param name="args"></param>
    protected virtual void OnMessageReceived(ConnectionMessageEventArgs args)
    {
        MessageReceived?.Invoke(this, args);
    }

    /// <summary>
    /// Invokes <see cref="Disconnected"/>.
    /// </summary>
    /// <param name="args"></param>
    protected virtual void OnDisconnected(ConnectionEventArgs args)
    {
        Disconnected?.Invoke(this, args);
    }

    /// <summary>
    /// Invokes <see cref="Connected"/>.
    /// </summary>
    /// <param name="args"></param>
    protected virtual void OnConnected(ConnectionEventArgs args)
    {
        Connected?.Invoke(this, args);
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
    /// Constructs a new <see cref="PipeClient"/> to connect to the <see cref="PipeServer"/> specified by <paramref name="pipeName"/>. <br/>
    /// Default reconnection interval - <see langword="100 ms"/>.
    /// </summary>
    /// <param name="pipeName">Name of the server's pipe.</param>
    /// <param name="serverName">The name of the server, default is local machine.</param>
    /// <param name="reconnectionInterval">Default reconnection interval - <see langword="100 ms"/>.</param>
    public PipeClient(string pipeName, string serverName = ".", TimeSpan? reconnectionInterval = default)
    {
        PipeName = pipeName;
        ServerName = serverName;

        ReconnectionInterval = reconnectionInterval ?? TimeSpan.FromMilliseconds(100);
        ReconnectionTimer = new System.Timers.Timer(ReconnectionInterval.TotalMilliseconds);
        ReconnectionTimer.Elapsed += (_, _) =>
        {
            try
            {
                if (!IsConnected && !IsConnecting)
                {
                    TryConnect(ReconnectionInterval);
                }
            }
            catch (Exception exception)
            {
                OnExceptionOccurred(exception);
            }
        };
    }

    #endregion

    #region Public methods

    /// <summary>
    /// Connects to the named pipe server. With <see cref="AutoReconnect"/> enabled,
    /// the first attempt is bounded by <see cref="ReconnectionInterval"/> and later
    /// attempts continue on the reconnect timer, allowing the client to start first.
    /// </summary>
    /// <exception cref="InvalidOperationException"></exception>
    public void Connect(CancellationToken cancellationToken = default)
    {
        if (AutoReconnect)
        {
            ReconnectionTimer.Start();

            if (!cancellationToken.CanBeCanceled)
            {
                TryConnect(ReconnectionInterval);
                return;
            }
        }

        ConnectCore(cancellationToken);
    }

    private void ConnectCore(CancellationToken cancellationToken, int timeout = Timeout.Infinite)
    {
        while (IsConnecting)
        {
            cancellationToken.WaitHandle.WaitOne(TimeSpan.FromMilliseconds(1));
            cancellationToken.ThrowIfCancellationRequested();
        }

        if (IsConnected)
        {
            return;
        }

        try
        {
            IsConnecting = true;

            var connectionPipeName = GetConnectionPipeName(timeout, cancellationToken);

            // Connect to the actual data pipe.
#pragma warning disable CA2000 // Dispose objects before losing scope
            var dataPipe = PipeClientFactory.CreateAndConnect(
                pipeName: connectionPipeName,
                serverName: ServerName,
                func: CreatePipeStreamForConnectionFunc ?? CreatePipeStreamFunc,
                timeout: timeout,
                cancellationToken: cancellationToken);
#pragma warning restore CA2000 // Dispose objects before losing scope

            var connection = CreateConnection(dataPipe, connectionPipeName, ServerName);
            Connection = connection;
            ConfigureConnection(connection);
            connection.Start();

            OnConnected(new ConnectionEventArgs(connection));

        }
        finally
        {
            IsConnecting = false;
        }
    }

    /// <summary>
    /// Disconnects from server.
    /// </summary>
    /// <param name="_"></param>
    /// <returns></returns>
    public void Disconnect(CancellationToken _ = default)
    {
        ReconnectionTimer.Stop();

        DisconnectInternal();
    }

    /// <summary>
    /// Sends a message to the server over a named pipe. <br/>
    /// If client is not connected, <see cref="InvalidOperationException"/> is occurred.
    /// </summary>
    /// <param name="value">Message to send to the server.</param>
    /// <param name="cancellationToken"></param>
    /// <exception cref="InvalidOperationException"></exception>
    public void Write(byte[] value, CancellationToken cancellationToken = default)
    {
        if (!IsConnected && AutoReconnect)
        {
            Connect(cancellationToken);
        }
        if (Connection == null)
        {
            throw new InvalidOperationException("Client is not connected");
        }

        Connection.Write(value, cancellationToken);
    }

    #endregion

    #region IDisposable

    /// <summary>
    /// Dispose internal resources.
    /// </summary>
    public void Dispose()
    {
        ReconnectionTimer.Dispose();

        DisconnectInternal();

        GC.SuppressFinalize(this);
    }

    #endregion

    #region Protected methods

    /// <summary>
    /// Creates the data connection used by this client.
    /// </summary>
    /// <param name="stream"></param>
    /// <param name="pipeName"></param>
    /// <param name="serverName"></param>
    /// <returns></returns>
    protected virtual PipeConnection CreateConnection(PipeStream stream, string pipeName, string serverName)
    {
        return new PipeConnection(stream, pipeName, serverName);
    }

    /// <summary>
    /// Subscribes to connection events.
    /// </summary>
    /// <param name="connection"></param>
    protected virtual void ConfigureConnection(PipeConnection connection)
    {
        connection = connection ?? throw new ArgumentNullException(nameof(connection));

        connection.Disconnected += (_, args) =>
        {
            try
            {
                if (ReferenceEquals(Connection, connection))
                {
                    Connection = null;
                }
                connection.Stop();
            }
            catch (Exception exception)
            {
                OnExceptionOccurred(exception);
            }

            OnDisconnected(args);
        };
        connection.MessageReceived += (_, args) => OnMessageReceived(args);
        connection.ExceptionOccurred += (_, args) => OnExceptionOccurred(args.Exception);
    }

    #endregion

    #region Private methods

    private void TryConnect(TimeSpan timeout)
    {
        try
        {
            ConnectCore(
                CancellationToken.None,
                timeout <= TimeSpan.Zero ? 1 : (int)Math.Min(timeout.TotalMilliseconds, int.MaxValue));
        }
        catch (TimeoutException)
        {
            // The server is not available yet. The reconnect timer will try again.
        }
    }

    private void DisconnectInternal()
    {
        if (Connection == null)
        {
            return;
        }

        Connection.Stop();
        Connection = null;
    }

    /// <summary>
    /// Get the name of the data pipe that should be used from now on by this NamedPipeClient.
    /// </summary>
    /// <exception cref="InvalidOperationException"></exception>
    /// <returns></returns>
    private string GetConnectionPipeName(
        int timeout = Timeout.Infinite,
        CancellationToken cancellationToken = default)
    {
#pragma warning disable CA2000 // Dispose objects before losing scope
        using var handshake = new H.Pipes.IO.PipeStreamWrapper(
            PipeClientFactory.CreateAndConnect(
                PipeName,
                ServerName,
                CreatePipeStreamFunc,
                timeout,
                cancellationToken));
#pragma warning restore CA2000 // Dispose objects before losing scope
        {
            var bytes = handshake.Read(cancellationToken);
            if (bytes == null)
            {
                throw new InvalidOperationException("Connection failed: Returned by server pipeName is null");
            }

            return Encoding.UTF8.GetString(bytes);
        }
    }

    #endregion
}

/// <summary>
/// Wraps a <see cref="NamedPipeClientStream"/>.
/// </summary>
/// <typeparam name="T">Reference type to read/write from the named pipe.</typeparam>
public class PipeClient<T> : PipeClient, IPipeClient<T>
{
    #region Properties

    /// <inheritdoc/>
    public IFormatter Formatter { get; }

    /// <inheritdoc/>
    public new PipeConnection<T>? Connection => base.Connection as PipeConnection<T>;

    #endregion

    #region Events

    /// <summary>
    /// Invoked whenever a message is received from the server.
    /// </summary>
    public new event EventHandler<ConnectionMessageEventArgs<T?>>? MessageReceived;

    /// <summary>
    /// Invoked when the client disconnects from the server (e.g., the pipe is closed or broken).
    /// </summary>
    public new event EventHandler<ConnectionEventArgs<T>>? Disconnected;

    /// <summary>
    /// Invoked after each the client connect to the server (include reconnects).
    /// </summary>
    public new event EventHandler<ConnectionEventArgs<T>>? Connected;

    /// <summary>
    /// Invokes <see cref="MessageReceived"/>.
    /// </summary>
    /// <param name="args"></param>
    protected virtual void OnMessageReceived(ConnectionMessageEventArgs<T?> args)
    {
        MessageReceived?.Invoke(this, args);
    }

    /// <inheritdoc/>
    protected override void OnDisconnected(ConnectionEventArgs args)
    {
        args = args ?? throw new ArgumentNullException(nameof(args));

        base.OnDisconnected(args);

        if (args.Connection is PipeConnection<T> connection)
        {
            Disconnected?.Invoke(this, new ConnectionEventArgs<T>(connection));
        }
    }

    /// <inheritdoc/>
    protected override void OnConnected(ConnectionEventArgs args)
    {
        args = args ?? throw new ArgumentNullException(nameof(args));

        base.OnConnected(args);

        if (args.Connection is PipeConnection<T> connection)
        {
            Connected?.Invoke(this, new ConnectionEventArgs<T>(connection));
        }
    }

    #endregion

    #region Constructors

    /// <summary>
    /// Constructs a new <see cref="PipeClient{T}"/> to connect to the <see cref="PipeServer{T}"/> specified by <paramref name="pipeName"/>. <br/>
    /// Default reconnection interval - <see langword="100 ms"/>.
    /// </summary>
    /// <param name="pipeName">Name of the server's pipe.</param>
    /// <param name="serverName">The name of the server, default is local machine.</param>
    /// <param name="reconnectionInterval">Default reconnection interval - <see langword="100 ms"/>.</param>
    /// <param name="formatter">Default formatter - <see cref="DefaultFormatter"/>.</param>
    public PipeClient(string pipeName, IFormatter formatter, string serverName = ".", TimeSpan? reconnectionInterval = default)
        : base(pipeName, serverName, reconnectionInterval)
    {
        Formatter = formatter;
    }

    /// <summary>
    /// Constructs a new <see cref="PipeClient{T}"/> to connect to the <see cref="PipeServer{T}"/> specified by <paramref name="pipeName"/>. <br/>
    /// Default reconnection interval - <see langword="100 ms"/>.
    /// </summary>
    /// <param name="pipeName">Name of the server's pipe.</param>
    /// <param name="serverName">The name of the server, default is local machine.</param>
    /// <param name="reconnectionInterval">Default reconnection interval - <see langword="100 ms"/>.</param>
#if NET6_0_OR_GREATER
    [System.Diagnostics.CodeAnalysis.RequiresUnreferencedCode("JSON serialization and deserialization might require types that cannot be statically analyzed. Use the overload that takes a JsonTypeInfo or JsonSerializerContext, or make sure all of the required types are preserved.")]
    [System.Diagnostics.CodeAnalysis.RequiresDynamicCode("JSON serialization and deserialization might require types that cannot be statically analyzed and might need runtime code generation. Use System.Text.Json source generation for native AOT applications.")]
#endif
    public PipeClient(string pipeName, string serverName = ".", TimeSpan? reconnectionInterval = default)
        : this(pipeName, new DefaultFormatter(), serverName, reconnectionInterval)
    {
    }

    #endregion

    #region Public methods

    /// <summary>
    /// Sends a message to the server over a named pipe. <br/>
    /// If client is not connected, <see cref="InvalidOperationException"/> is occurred.
    /// </summary>
    /// <param name="value">Message to send to the server.</param>
    /// <param name="cancellationToken"></param>
    /// <exception cref="InvalidOperationException"></exception>
    public void Write(T value, CancellationToken cancellationToken = default)
    {
        if (!IsConnected && AutoReconnect)
        {
            Connect(cancellationToken);
        }
        if (Connection == null)
        {
            throw new InvalidOperationException("Client is not connected");
        }

        Connection.Write(value, cancellationToken);
    }

    #endregion

    #region Protected methods

    /// <inheritdoc/>
    protected override PipeConnection CreateConnection(PipeStream stream, string pipeName, string serverName)
    {
        return new PipeConnection<T>(stream, pipeName, Formatter, serverName);
    }

    /// <inheritdoc/>
    protected override void ConfigureConnection(PipeConnection connection)
    {
        base.ConfigureConnection(connection);

        if (connection is PipeConnection<T> typedConnection)
        {
            typedConnection.MessageReceived += (_, args) => OnMessageReceived(args);
        }
    }

    #endregion
}
