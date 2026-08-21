using H.Formatters;

namespace H.Pipes.Bidirectional;

public interface IPipeBiDiServer : IDisposable
{
    event Action<IPipeBiDiServer, string>? OnClientConnected;
    event Action<IPipeBiDiServer, string>? OnClientDisconnected;

    IEnumerable<string> ConnectedClients { get; }
    int ConnectedClientCount { get; }
    IEnumerable<string> RequestHandlerKeys { get; }

    bool StartServer(string pipeName, string serviceKey, IFormatter? formatter = null);

    TResponse SendRequestToClient<TRequest, TResponse>(
        string clientKey,
        string clientTopicRouter,
        TRequest request,
        TimeSpan timeout);

    void BroadcastRequest<TRequest>(TRequest request);

    void RegisterRequestHandler<TRequest, TResponse>(
        string topicRouter,
        Func<TRequest, TResponse> handler);

    void RegisterRequestHandlerWithClient<TRequest, TResponse>(
        string topicRouter,
        Func<string, TRequest, TResponse> handler);
}
