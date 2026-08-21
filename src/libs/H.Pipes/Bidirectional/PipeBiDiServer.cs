using System.Collections.Concurrent;
using System.Text;
using H.Formatters;
using H.Pipes.Args;

namespace H.Pipes.Bidirectional;

/// <summary>
/// Synchronous bidirectional named-pipe server.
/// </summary>
public sealed class PipeBiDiServer : IPipeBiDiServer
{
    private readonly IRpcLogger? _logger;
    private readonly ConcurrentDictionary<Guid, PendingRequest> _pendingRequests = new();
    private readonly ConcurrentDictionary<string, Func<string, byte[], byte[]>> _requestHandlers = new();
    private readonly ConcurrentDictionary<string, ClientInfo> _connectedClients = new();
    private readonly ConcurrentDictionary<string, string> _pipeNameToKey = new();

    private PipeServer<MessageEnvelope>? _pipeServer;
    private IFormatter? _formatter;
    private string _serviceKey = string.Empty;
    private bool _disposed;

    public event Action<IPipeBiDiServer, string>? OnClientConnected;
    public event Action<IPipeBiDiServer, string>? OnClientDisconnected;

    public IEnumerable<string> ConnectedClients => _connectedClients.Keys;
    public int ConnectedClientCount => _connectedClients.Count;
    public IEnumerable<string> RequestHandlerKeys => _requestHandlers.Keys;

    public PipeBiDiServer(IRpcLogger? logger = null)
    {
        _logger = logger;
    }

    public bool StartServer(string pipeName, string serviceKey, IFormatter? formatter = null)
    {
        if (string.IsNullOrEmpty(pipeName))
        {
            throw new ArgumentNullException(nameof(pipeName));
        }
        if (string.IsNullOrEmpty(serviceKey))
        {
            throw new ArgumentNullException(nameof(serviceKey));
        }
        if (_pipeServer != null)
        {
            throw new InvalidOperationException("Server has already been started.");
        }

        _serviceKey = serviceKey;
        _formatter = formatter ?? new H.Formatters.BinaryFormatter();

        var pipeServer = new PipeServer<MessageEnvelope>(pipeName, _formatter);
        pipeServer.MessageReceived += OnReceiveReady;
        pipeServer.ClientConnected += OnPipeClientConnected;
        pipeServer.ClientDisconnected += OnPipeClientDisconnected;
        pipeServer.ExceptionOccurred += OnPipeException;

        _pipeServer = pipeServer;
        try
        {
            pipeServer.Start();
        }
        catch
        {
            pipeServer.Dispose();
            _pipeServer = null;
            _formatter = null;
            throw;
        }
        _logger?.Info("Server started and listening on " + pipeName);
        return true;
    }

    public TResponse SendRequestToClient<TRequest, TResponse>(
        string clientKey,
        string clientTopicRouter,
        TRequest request,
        TimeSpan timeout)
    {
        ThrowIfNotStarted();
        if (!_connectedClients.TryGetValue(clientKey, out var clientInfo))
        {
            throw new InvalidOperationException($"Client '{clientKey}' is not connected.");
        }

        var correlationId = Guid.NewGuid();
        using var pending = new PendingRequest(clientKey);
        if (!_pendingRequests.TryAdd(correlationId, pending))
        {
            throw new InvalidOperationException("Unable to register pending request.");
        }

        try
        {
            SendMessageToClient(clientInfo, new MessageEnvelope
            {
                CorrelationId = correlationId,
                Type = MessageType.Request,
                Payload = SerializeObject(request),
                Timestamp = DateTime.UtcNow,
                ServiceKey = _serviceKey,
                ClientKey = clientKey,
                TopicRouter = clientTopicRouter,
            });

            if (!pending.WaitHandle.WaitOne(timeout))
            {
                throw new TimeoutException(
                    $"Request to client '{clientKey}' timed out after {timeout.TotalSeconds}s");
            }
            if (pending.Exception != null)
            {
                throw pending.Exception;
            }

            return DeserializeObject<TResponse>(pending.Response!);
        }
        finally
        {
            _pendingRequests.TryRemove(correlationId, out _);
        }
    }

    public void BroadcastRequest<TRequest>(TRequest request)
    {
        ThrowIfNotStarted();
        var payload = SerializeObject(request);

        foreach (var client in _connectedClients.Values)
        {
            foreach (var topicRouter in client.TopicRouters)
            {
                SendMessageToClient(client, new MessageEnvelope
                {
                    CorrelationId = Guid.NewGuid(),
                    Type = MessageType.Request,
                    Payload = payload,
                    Timestamp = DateTime.UtcNow,
                    ServiceKey = _serviceKey,
                    ClientKey = client.ClientKey,
                    TopicRouter = topicRouter,
                });
            }
        }
    }

    public void RegisterRequestHandler<TRequest, TResponse>(
        string topicRouter,
        Func<TRequest, TResponse> handler)
    {
        handler = handler ?? throw new ArgumentNullException(nameof(handler));
        RegisterHandler<TRequest, TResponse>(topicRouter, (_, request) => handler(request));
    }

    public void RegisterRequestHandlerWithClient<TRequest, TResponse>(
        string topicRouter,
        Func<string, TRequest, TResponse> handler)
    {
        handler = handler ?? throw new ArgumentNullException(nameof(handler));
        RegisterHandler(topicRouter, handler);
    }

    private void RegisterHandler<TRequest, TResponse>(
        string topicRouter,
        Func<string, TRequest, TResponse> handler)
    {
        if (string.IsNullOrEmpty(topicRouter))
        {
            throw new ArgumentNullException(nameof(topicRouter));
        }

        _requestHandlers[topicRouter] = (clientKey, payload) =>
        {
            var request = DeserializeObject<TRequest>(payload);
            return SerializeObject(handler(clientKey, request));
        };
    }

    private void OnReceiveReady(object? sender, ConnectionMessageEventArgs<MessageEnvelope?> args)
    {
        var envelope = args.Message;
        if (envelope == null)
        {
            return;
        }

        var client = UpdateClientConnection(envelope.ClientKey, args.Connection.PipeName);
        switch (envelope.Type)
        {
            case MessageType.Request:
                ThreadPool.QueueUserWorkItem(_ => HandleIncomingRequest(client, envelope));
                break;
            case MessageType.Response:
            case MessageType.Error:
                HandleResponse(envelope);
                break;
            case MessageType.Heartbeat:
                UpdateClientHeartbeat(client, envelope);
                break;
        }
    }

    private ClientInfo UpdateClientConnection(string clientKey, string pipeName)
    {
        var isNewClient = !_connectedClients.ContainsKey(clientKey);
        _pipeNameToKey[pipeName] = clientKey;

        var client = _connectedClients.AddOrUpdate(
            clientKey,
            _ => new ClientInfo(clientKey, pipeName),
            (_, existing) =>
            {
                existing.PipeName = pipeName;
                existing.LastSeen = DateTime.UtcNow;
                return existing;
            });

        if (isNewClient)
        {
            OnClientConnected?.Invoke(this, clientKey);
        }
        return client;
    }

    private void UpdateClientHeartbeat(ClientInfo client, MessageEnvelope envelope)
    {
        client.LastSeen = DateTime.UtcNow;
        client.TopicRouters = (envelope.TopicRouter ?? string.Empty).Split(
            new[] { "," },
            StringSplitOptions.RemoveEmptyEntries);

        SendMessageToClient(client, new MessageEnvelope
        {
            CorrelationId = envelope.CorrelationId,
            Type = MessageType.Heartbeat,
            ServiceKey = _serviceKey,
            Timestamp = client.LastSeen,
            ClientKey = client.ClientKey,
        });
    }

    private void HandleIncomingRequest(ClientInfo client, MessageEnvelope envelope)
    {
        try
        {
            if (!_requestHandlers.TryGetValue(envelope.TopicRouter, out var handler))
            {
                SendErrorToClient(client, envelope, "No handler registered for topic: " + envelope.TopicRouter);
                return;
            }

            SendMessageToClient(client, new MessageEnvelope
            {
                CorrelationId = envelope.CorrelationId,
                Type = MessageType.Response,
                ServiceKey = _serviceKey,
                Payload = handler(client.ClientKey, envelope.Payload),
                Timestamp = DateTime.UtcNow,
                ClientKey = client.ClientKey,
                TopicRouter = envelope.TopicRouter,
            });
        }
        catch (Exception exception)
        {
            _logger?.Error("Error handling server request", exception);
            TrySendErrorToClient(client, envelope, exception.Message);
        }
    }

    private void HandleResponse(MessageEnvelope envelope)
    {
        if (!_pendingRequests.TryGetValue(envelope.CorrelationId, out var pending))
        {
            return;
        }

        if (envelope.Type == MessageType.Error)
        {
            pending.Exception = new RemoteException(Encoding.UTF8.GetString(envelope.Payload));
        }
        else
        {
            pending.Response = envelope.Payload;
        }
        try
        {
            pending.WaitHandle.Set();
        }
        catch (ObjectDisposedException)
        {
            // The request timed out while this response was being dispatched.
        }
    }

    private void SendErrorToClient(ClientInfo client, MessageEnvelope request, string errorMessage)
    {
        SendMessageToClient(client, new MessageEnvelope
        {
            CorrelationId = request.CorrelationId,
            Type = MessageType.Error,
            Payload = Encoding.UTF8.GetBytes(errorMessage),
            Timestamp = DateTime.UtcNow,
            ServiceKey = _serviceKey,
            ClientKey = client.ClientKey,
            TopicRouter = request.TopicRouter,
        });
    }

    private void TrySendErrorToClient(ClientInfo client, MessageEnvelope request, string errorMessage)
    {
        try
        {
            SendErrorToClient(client, request, errorMessage);
        }
        catch (Exception exception)
        {
            _logger?.Error("Error sending server error response", exception);
        }
    }

    private void SendMessageToClient(ClientInfo client, MessageEnvelope envelope)
    {
        ThrowIfNotStarted();
        _pipeServer!.Write(envelope, client.PipeName);
    }

    private byte[] SerializeObject<T>(T value)
    {
        return _formatter!.Serialize(value);
    }

    private T DeserializeObject<T>(byte[] data)
    {
        return _formatter!.Deserialize<T>(data)!;
    }

    private void OnPipeClientConnected(object? sender, ConnectionEventArgs<MessageEnvelope> args)
    {
        _pipeNameToKey.TryAdd(args.Connection.PipeName, string.Empty);
    }

    private void OnPipeClientDisconnected(object? sender, ConnectionEventArgs<MessageEnvelope> args)
    {
        if (_pipeNameToKey.TryRemove(args.Connection.PipeName, out var clientKey) &&
            !string.IsNullOrEmpty(clientKey) &&
            _connectedClients.TryRemove(clientKey, out _))
        {
            OnClientDisconnected?.Invoke(this, clientKey);
        }
    }

    private void OnPipeException(object? sender, Args.ExceptionEventArgs args)
    {
        _logger?.Error("Server pipe error", args.Exception);
    }

    private void ThrowIfNotStarted()
    {
        if (_disposed)
        {
            throw new ObjectDisposedException(nameof(PipeBiDiServer));
        }
        if (_pipeServer == null || _formatter == null)
        {
            throw new InvalidOperationException("Server is not started.");
        }
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        foreach (var pending in _pendingRequests.Values)
        {
            pending.Exception = new ObjectDisposedException(nameof(PipeBiDiServer));
            pending.WaitHandle.Set();
        }
        _pendingRequests.Clear();

        _pipeServer?.Stop();
        _pipeServer?.Dispose();
        _pipeServer = null;
        _connectedClients.Clear();
        _pipeNameToKey.Clear();
        GC.SuppressFinalize(this);
    }

    private sealed class PendingRequest : IDisposable
    {
        public ManualResetEvent WaitHandle { get; } = new(false);
        public string ClientKey { get; }
        public byte[]? Response { get; set; }
        public Exception? Exception { get; set; }

        public PendingRequest(string clientKey)
        {
            ClientKey = clientKey;
        }

        public void Dispose()
        {
            WaitHandle.Dispose();
        }
    }

    private sealed class ClientInfo
    {
        public string ClientKey { get; }
        public string PipeName { get; set; }
        public DateTime ConnectedAt { get; } = DateTime.UtcNow;
        public DateTime LastSeen { get; set; } = DateTime.UtcNow;
        public string[] TopicRouters { get; set; } = new string[0];

        public ClientInfo(string clientKey, string pipeName)
        {
            ClientKey = clientKey;
            PipeName = pipeName;
        }
    }
}
