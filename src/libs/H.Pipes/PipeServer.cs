using System.IO.Pipes;
using System.Text;
using H.Formatters;
using H.Pipes.Args;
using H.Pipes.Factories;
using H.Pipes.IO;
using H.Pipes.Utilities;

namespace H.Pipes;

/// <summary>
/// Wraps a <see cref="NamedPipeServerStream"/> and provides multiple simultaneous client connection handling.
/// </summary>
public class PipeServer : IPipeServer
{
    #region Properties

    /// <inheritdoc />
    public string PipeName { get; }

    /// <inheritdoc />
    public Func<string, NamedPipeServerStream>? CreatePipeStreamFunc { get; set; }

    /// <summary>
    /// If set, used instead of CreatePipeStreamFunc for connections.
    /// </summary>
    public Func<string, NamedPipeServerStream>? CreatePipeStreamForConnectionFunc { get; set; }

    /// <inheritdoc />
    public Action<NamedPipeServerStream>? PipeStreamInitializeAction { get; set; }

    /// <summary>
    /// Indicates whether to wait for a name to be released when calling Start().
    /// </summary>
    public bool WaitFreePipe { get; set; }

    /// <summary>
    /// All connections(include disconnected clients).
    /// </summary>
    private List<PipeConnection> Connections { get; } = new();

    /// <summary>
    /// Connected clients.
    /// </summary>
    public ICollection<PipeConnection> ConnectedClients => Connections
        .Where(connection => connection.IsConnected)
        .ToList();

    /// <inheritdoc />
    public bool IsStarted => ListenWorker?.IsRunning == true;

    private ThreadWorker? ListenWorker { get; set; }

    private volatile bool _isDisposed;

    #endregion

    #region Events

    /// <inheritdoc />
    public event EventHandler<ConnectionEventArgs>? ClientConnected;

    /// <inheritdoc />
    public event EventHandler<ConnectionEventArgs>? ClientDisconnected;

    /// <inheritdoc />
    public event EventHandler<ConnectionMessageEventArgs>? MessageReceived;

    /// <inheritdoc />
    public event EventHandler<ExceptionEventArgs>? ExceptionOccurred;

    /// <summary>
    /// Invokes <see cref="ClientConnected"/>.
    /// </summary>
    /// <param name="args"></param>
    protected virtual void OnClientConnected(ConnectionEventArgs args)
    {
        ClientConnected?.Invoke(this, args);
    }

    /// <summary>
    /// Invokes <see cref="ClientDisconnected"/>.
    /// </summary>
    /// <param name="args"></param>
    protected virtual void OnClientDisconnected(ConnectionEventArgs args)
    {
        ClientDisconnected?.Invoke(this, args);
    }

    /// <summary>
    /// Invokes <see cref="MessageReceived"/>.
    /// </summary>
    /// <param name="args"></param>
    protected virtual void OnMessageReceived(ConnectionMessageEventArgs args)
    {
        MessageReceived?.Invoke(this, args);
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
    /// Constructs a new <c>NamedPipeServer</c> object that listens for client connections on the given <paramref name="pipeName"/>.
    /// </summary>
    /// <param name="pipeName">Name of the pipe to listen on.</param>
    public PipeServer(string pipeName)
    {
        PipeName = pipeName;
    }

    #endregion

    #region Public methods

    /// <inheritdoc />
    public void Start(CancellationToken cancellationToken = default)
    {
        if (IsStarted)
        {
            throw new InvalidOperationException("Server already started");
        }

        Stop(cancellationToken);

        using var started = new ManualResetEventSlim(false);
        Exception? startException = null;
        var startSignaled = 0;
        Action<Exception?> signalStart = exception =>
        {
            if (Interlocked.CompareExchange(ref startSignaled, 1, 0) == 0)
            {
                startException = exception;
                started.Set();
            }
        };

        ListenWorker = new ThreadWorker(token =>
        {
            while (!token.IsCancellationRequested)
            {
                try
                {
                    var connectionPipeName = $"{PipeName}_{Guid.NewGuid()}";

                    // Send the client the name of the data pipe to use.
                    try
                    {
                        using var serverStream = CreatePipeStreamFunc?.Invoke(PipeName) ?? PipeServerFactory.Create(PipeName);
                        {
                            PipeStreamInitializeAction?.Invoke(serverStream);

                            signalStart(null);

                            using (PipeCancellation.RegisterWaitForConnection(PipeName, serverStream, token))
                            {
                                serverStream.WaitForConnection();
                            }
                            token.ThrowIfCancellationRequested();

                            using var handshakeWrapper = new PipeStreamWrapper(serverStream);
                            {
                                handshakeWrapper.Write(Encoding.UTF8.GetBytes(connectionPipeName), token);
                            }
                        }
                    }
                    catch (Exception exception)
                    {
                        if (WaitFreePipe)
                        {
                            throw;
                        }

                        signalStart(exception);
                        break;
                    }

                    // Wait for the client to connect to the data pipe.
                    var connectionStream = (CreatePipeStreamForConnectionFunc ?? CreatePipeStreamFunc)?
                        .Invoke(connectionPipeName) ?? PipeServerFactory.Create(connectionPipeName);

                    PipeStreamInitializeAction?.Invoke(connectionStream);

                    try
                    {
                        using (PipeCancellation.RegisterWaitForConnection(connectionPipeName, connectionStream, token))
                        {
                            connectionStream.WaitForConnection();
                        }
                        token.ThrowIfCancellationRequested();
                    }
                    catch
                    {
                        connectionStream.Dispose();
                        token.ThrowIfCancellationRequested();
                        throw;
                    }

                    // Add the client's connection to the list of connections.
                    var connection = CreateConnection(connectionStream, connectionPipeName);
                    ConfigureConnection(connection);
                    connection.Start();

                    Connections.Add(connection);

                    OnClientConnected(new ConnectionEventArgs(connection));
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
                // Catch the IOException that is raised if the pipe is broken or disconnected.
                catch (IOException)
                {
                    token.WaitHandle.WaitOne(TimeSpan.FromMilliseconds(1));
                    token.ThrowIfCancellationRequested();
                }
                catch (Exception exception)
                {
                    signalStart(exception);
                    OnExceptionOccurred(exception);
                    break;
                }
            }
        }, OnExceptionOccurred);

        try
        {
            started.Wait(cancellationToken);
            if (startException != null)
            {
                throw startException;
            }
        }
        catch
        {
            Stop(cancellationToken);

            throw;
        }

    }

    /// <summary>
    /// Sends a message to all connected clients synchronously.
    /// </summary>
    /// <param name="value"></param>
    /// <param name="cancellationToken"></param>
    public void Write(byte[] value, CancellationToken cancellationToken = default)
    {
        Write(value, predicate: null, cancellationToken);
    }

    /// <summary>
    /// Sends a message to all connected clients synchronously.
    /// </summary>
    /// <param name="value"></param>
    /// <param name="predicate"></param>
    /// <param name="cancellationToken"></param>
    public void Write(byte[] value, Predicate<PipeConnection>? predicate, CancellationToken cancellationToken = default)
    {
        foreach (var connection in Connections.Where(connection => connection.IsConnected && (predicate == null || predicate(connection))))
        {
            connection.Write(value, cancellationToken);
        }
    }

    /// <summary>
    /// Sends a message to the given client by pipe name.
    /// </summary>
    /// <param name="value"></param>
    /// <param name="pipeName"></param>
    /// <param name="cancellationToken"></param>
    public void Write(byte[] value, string pipeName, CancellationToken cancellationToken = default)
    {
        Write(value, connection => connection.PipeName == pipeName, cancellationToken);
    }

    /// <inheritdoc />
    public void Stop(CancellationToken _ = default)
    {
        if (ListenWorker != null)
        {
            ListenWorker.Stop();

            ListenWorker = null;
        }

        var connections = Connections.ToList();

        Connections.Clear();

        foreach (var connection in connections)
        {
            connection.Stop();
        }
    }

    #endregion

    #region IDisposable

    /// <inheritdoc />
    public void Dispose()
    {
        if (_isDisposed)
        {
            return;
        }

        _isDisposed = true;

        Stop();

        GC.SuppressFinalize(this);
    }

    #endregion

    #region Protected methods

    /// <summary>
    /// Creates a connection for a connected client stream.
    /// </summary>
    /// <param name="stream"></param>
    /// <param name="pipeName"></param>
    /// <returns></returns>
    protected virtual PipeConnection CreateConnection(PipeStream stream, string pipeName)
    {
        return new PipeConnection(stream, pipeName);
    }

    /// <summary>
    /// Subscribes to connection events.
    /// </summary>
    /// <param name="connection"></param>
    protected virtual void ConfigureConnection(PipeConnection connection)
    {
        connection = connection ?? throw new ArgumentNullException(nameof(connection));

        connection.MessageReceived += (_, args) => OnMessageReceived(args);
        connection.Disconnected += (_, args) => OnClientDisconnected(args);
        connection.ExceptionOccurred += (_, args) => OnExceptionOccurred(args.Exception);
    }

    #endregion
}

/// <summary>
/// Wraps a <see cref="NamedPipeServerStream"/> and provides multiple simultaneous client connection handling.
/// </summary>
/// <typeparam name="T">Reference type to read/write from the named pipe.</typeparam>
public class PipeServer<T> : PipeServer, IPipeServer<T>
{
    #region Properties

    /// <inheritdoc />
    public IFormatter Formatter { get; set; }

    /// <summary>
    /// Connected clients.
    /// </summary>
    public new ICollection<PipeConnection<T>> ConnectedClients => base.ConnectedClients
        .OfType<PipeConnection<T>>()
        .ToList();

    #endregion

    #region Events

    /// <inheritdoc />
    public new event EventHandler<ConnectionEventArgs<T>>? ClientConnected;

    /// <inheritdoc />
    public new event EventHandler<ConnectionEventArgs<T>>? ClientDisconnected;

    /// <inheritdoc />
    public new event EventHandler<ConnectionMessageEventArgs<T?>>? MessageReceived;

    /// <summary>
    /// Invokes <see cref="MessageReceived"/>.
    /// </summary>
    /// <param name="args"></param>
    protected virtual void OnMessageReceived(ConnectionMessageEventArgs<T?> args)
    {
        MessageReceived?.Invoke(this, args);
    }

    /// <inheritdoc />
    protected override void OnClientConnected(ConnectionEventArgs args)
    {
        args = args ?? throw new ArgumentNullException(nameof(args));

        base.OnClientConnected(args);

        if (args.Connection is PipeConnection<T> connection)
        {
            ClientConnected?.Invoke(this, new ConnectionEventArgs<T>(connection));
        }
    }

    /// <inheritdoc />
    protected override void OnClientDisconnected(ConnectionEventArgs args)
    {
        args = args ?? throw new ArgumentNullException(nameof(args));

        base.OnClientDisconnected(args);

        if (args.Connection is PipeConnection<T> connection)
        {
            ClientDisconnected?.Invoke(this, new ConnectionEventArgs<T>(connection));
        }
    }

    #endregion

    #region Constructors

    /// <summary>
    /// Constructs a new <c>NamedPipeServer</c> object that listens for client connections on the given <paramref name="pipeName"/>.
    /// </summary>
    /// <param name="pipeName">Name of the pipe to listen on.</param>
    /// <param name="formatter">Default formatter - <see cref="DefaultFormatter"/>.</param>
    public PipeServer(string pipeName, IFormatter formatter) : base(pipeName)
    {
        Formatter = formatter;
    }

    /// <summary>
    /// Constructs a new <c>NamedPipeServer</c> object that listens for client connections on the given <paramref name="pipeName"/>.
    /// </summary>
    /// <param name="pipeName">Name of the pipe to listen on.</param>
#if NET6_0_OR_GREATER
    [System.Diagnostics.CodeAnalysis.RequiresUnreferencedCode("JSON serialization and deserialization might require types that cannot be statically analyzed. Use the overload that takes a JsonTypeInfo or JsonSerializerContext, or make sure all of the required types are preserved.")]
    [System.Diagnostics.CodeAnalysis.RequiresDynamicCode("JSON serialization and deserialization might require types that cannot be statically analyzed and might need runtime code generation. Use System.Text.Json source generation for native AOT applications.")]
#endif
    public PipeServer(string pipeName) : this(pipeName, new DefaultFormatter())
    {
    }

    #endregion

    #region Public methods

    /// <summary>
    /// Sends a message to all connected clients synchronously.
    /// </summary>
    /// <param name="value"></param>
    /// <param name="cancellationToken"></param>
    public void Write(T value, CancellationToken cancellationToken = default)
    {
        Write(value, predicate: null, cancellationToken);
    }

    /// <summary>
    /// Sends a message to all connected clients synchronously.
    /// </summary>
    /// <param name="value"></param>
    /// <param name="predicate"></param>
    /// <param name="cancellationToken"></param>
    public void Write(T value, Predicate<PipeConnection<T>>? predicate, CancellationToken cancellationToken = default)
    {
        foreach (var connection in ConnectedClients.Where(connection => predicate == null || predicate(connection)))
        {
            connection.Write(value, cancellationToken);
        }
    }

    /// <summary>
    /// Sends a message to the given client by pipe name.
    /// </summary>
    /// <param name="value"></param>
    /// <param name="pipeName"></param>
    /// <param name="cancellationToken"></param>
    public void Write(T value, string pipeName, CancellationToken cancellationToken = default)
    {
        Write(value, connection => connection.PipeName == pipeName, cancellationToken);
    }

    #endregion

    #region Protected methods

    /// <inheritdoc />
    protected override PipeConnection CreateConnection(PipeStream stream, string pipeName)
    {
        return new PipeConnection<T>(stream, pipeName, Formatter);
    }

    /// <inheritdoc />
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
