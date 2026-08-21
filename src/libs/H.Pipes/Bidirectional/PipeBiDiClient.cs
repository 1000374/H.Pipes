using System.Collections.Concurrent;
using System.Text;
using H.Formatters;
using H.Pipes.Args;

namespace H.Pipes.Bidirectional;

/// <summary>
/// Synchronous bidirectional named-pipe client.
/// </summary>
public sealed class PipeBiDiClient : IPipeBiDiClient
{
    private readonly IRpcLogger? _logger;
    private readonly ConcurrentDictionary<Guid, PendingRequest> _pendingRequests = new();
    private readonly ConcurrentDictionary<string, Func<byte[], byte[]>> _requestHandlers = new();

    private PipeClient<MessageEnvelope>? _pipeClient;
    private Timer? _heartbeatTimer;
    private IFormatter? _formatter;
    private string _clientKey = string.Empty;
    private bool _disposed;
    private bool _isConnected;

    public event Action<IPipeBiDiClient, string>? OnConnected;
    public event Action<IPipeBiDiClient, string>? OnDisconnected;

    public IEnumerable<string> RequestHandlerKeys => _requestHandlers.Keys;

    public PipeBiDiClient(IRpcLogger? logger = null)
    {
        _logger = logger;
    }

    public bool StartClient(string pipeName, string clientKey, IFormatter? formatter = null)
    {
        if (string.IsNullOrEmpty(pipeName))
        {
            throw new ArgumentNullException(nameof(pipeName));
        }
        if (string.IsNullOrEmpty(clientKey))
        {
            throw new ArgumentNullException(nameof(clientKey));
        }
        if (_pipeClient != null)
        {
            throw new InvalidOperationException("Client has already been started.");
        }

        _clientKey = clientKey;
        _formatter = formatter ?? new H.Formatters.BinaryFormatter();

        var pipeClient = new PipeClient<MessageEnvelope>(pipeName, _formatter);
        pipeClient.MessageReceived += OnReceiveReady;
        pipeClient.Connected += OnPipeConnected;
        pipeClient.Disconnected += OnPipeDisconnected;
        pipeClient.ExceptionOccurred += OnPipeException;

        _pipeClient = pipeClient;
        try
        {
            pipeClient.Connect();
        }
        catch
        {
            pipeClient.Dispose();
            _pipeClient = null;
            _formatter = null;
            throw;
        }
        _heartbeatTimer = new Timer(_ => TrySendHeartbeat(), null, 1000, 5000);

        _logger?.Info("Client started and connected to " + pipeName);
        return true;
    }

    public TResponse SendRequest<TRequest, TResponse>(
        string serviceKey,
        string serviceTopicRouter,
        TRequest request,
        TimeSpan timeout)
    {
        ThrowIfNotStarted();

        var correlationId = Guid.NewGuid();
        using var pending = new PendingRequest(serviceKey);
        if (!_pendingRequests.TryAdd(correlationId, pending))
        {
            throw new InvalidOperationException("Unable to register pending request.");
        }

        try
        {
            SendMessage(new MessageEnvelope
            {
                CorrelationId = correlationId,
                Type = MessageType.Request,
                Payload = SerializeObject(request),
                Timestamp = DateTime.UtcNow,
                ServiceKey = serviceKey,
                ClientKey = _clientKey,
                TopicRouter = serviceTopicRouter,
            });

            if (!pending.WaitHandle.WaitOne(timeout))
            {
                throw new TimeoutException(
                    $"Request to service '{serviceKey}' timed out after {timeout.TotalSeconds}s");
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

    public void RegisterRequestHandler<TRequest, TResponse>(
        string topicRouter,
        Func<TRequest, TResponse> handler)
    {
        if (string.IsNullOrEmpty(topicRouter))
        {
            throw new ArgumentNullException(nameof(topicRouter));
        }
        handler = handler ?? throw new ArgumentNullException(nameof(handler));

        _requestHandlers[topicRouter] = payload =>
        {
            var request = DeserializeObject<TRequest>(payload);
            return SerializeObject(handler(request));
        };
    }

    private void OnReceiveReady(object? sender, ConnectionMessageEventArgs<MessageEnvelope?> args)
    {
        var envelope = args.Message;
        if (envelope == null)
        {
            return;
        }

        switch (envelope.Type)
        {
            case MessageType.Response:
            case MessageType.Error:
                HandleResponse(envelope);
                break;
            case MessageType.Request:
                ThreadPool.QueueUserWorkItem(_ => HandleIncomingRequest(envelope));
                break;
            case MessageType.Heartbeat:
                if (!_isConnected)
                {
                    _isConnected = true;
                    OnConnected?.Invoke(this, _clientKey);
                }
                break;
        }
    }

    private void HandleIncomingRequest(MessageEnvelope envelope)
    {
        try
        {
            if (!_requestHandlers.TryGetValue(envelope.TopicRouter, out var handler))
            {
                SendError(envelope, "No handler registered for topic: " + envelope.TopicRouter);
                return;
            }

            SendMessage(new MessageEnvelope
            {
                CorrelationId = envelope.CorrelationId,
                Type = MessageType.Response,
                Payload = handler(envelope.Payload),
                Timestamp = DateTime.UtcNow,
                ServiceKey = envelope.ServiceKey,
                ClientKey = _clientKey,
                TopicRouter = envelope.TopicRouter,
            });
        }
        catch (Exception exception)
        {
            _logger?.Error("Error handling client request", exception);
            TrySendError(envelope, exception.Message);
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

    private void SendError(MessageEnvelope request, string errorMessage)
    {
        SendMessage(new MessageEnvelope
        {
            CorrelationId = request.CorrelationId,
            Type = MessageType.Error,
            Payload = Encoding.UTF8.GetBytes(errorMessage),
            Timestamp = DateTime.UtcNow,
            ServiceKey = request.ServiceKey,
            ClientKey = _clientKey,
            TopicRouter = request.TopicRouter,
        });
    }

    private void TrySendError(MessageEnvelope request, string errorMessage)
    {
        try
        {
            SendError(request, errorMessage);
        }
        catch (Exception exception)
        {
            _logger?.Error("Error sending client error response", exception);
        }
    }

    private void TrySendHeartbeat()
    {
        try
        {
            SendMessage(new MessageEnvelope
            {
                CorrelationId = Guid.NewGuid(),
                Type = MessageType.Heartbeat,
                Timestamp = DateTime.UtcNow,
                ClientKey = _clientKey,
                TopicRouter = string.Join(",", RequestHandlerKeys),
            });
        }
        catch (Exception exception)
        {
            if (!exception.Message.Equals("Client is not connected", StringComparison.OrdinalIgnoreCase))
                _logger?.Error("Error sending heartbeat", exception);
        }
    }

    private void SendMessage(MessageEnvelope envelope)
    {
        ThrowIfNotStarted();
        _pipeClient!.Write(envelope);
    }

    private byte[] SerializeObject<T>(T value)
    {
        return _formatter!.Serialize(value);
    }

    private T DeserializeObject<T>(byte[] data)
    {
        return _formatter!.Deserialize<T>(data)!;
    }

    private void OnPipeConnected(object? sender, ConnectionEventArgs<MessageEnvelope> args)
    {
        _isConnected = true;
        OnConnected?.Invoke(this, _clientKey);
        _logger?.Info("Client connected: " + args.Connection.PipeName + "_" + _clientKey);
    }

    private void OnPipeDisconnected(object? sender, ConnectionEventArgs<MessageEnvelope> args)
    {
        _isConnected = false;
        OnDisconnected?.Invoke(this, _clientKey);
        _logger?.Info("Client disconnected: " + args.Connection.PipeName + "_" + _clientKey);
    }

    private void OnPipeException(object? sender, Args.ExceptionEventArgs args)
    {
        _logger?.Error("Client pipe error", args.Exception);
    }

    private void ThrowIfNotStarted()
    {
        if (_disposed)
        {
            throw new ObjectDisposedException(nameof(PipeBiDiClient));
        }
        if (_pipeClient == null || _formatter == null)
        {
            throw new InvalidOperationException("Client is not started.");
        }
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _heartbeatTimer?.Dispose();
        _heartbeatTimer = null;

        foreach (var pending in _pendingRequests.Values)
        {
            pending.Exception = new ObjectDisposedException(nameof(PipeBiDiClient));
            pending.WaitHandle.Set();
        }
        _pendingRequests.Clear();

        _pipeClient?.Disconnect();
        _pipeClient?.Dispose();
        _pipeClient = null;
        GC.SuppressFinalize(this);
    }

    private sealed class PendingRequest : IDisposable
    {
        public ManualResetEvent WaitHandle { get; } = new(false);
        public string ServiceKey { get; }
        public byte[]? Response { get; set; }
        public Exception? Exception { get; set; }

        public PendingRequest(string serviceKey)
        {
            ServiceKey = serviceKey;
        }

        public void Dispose()
        {
            WaitHandle.Dispose();
        }
    }
}
