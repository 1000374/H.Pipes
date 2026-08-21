using H.Formatters;

namespace H.Pipes.Bidirectional;

public interface IPipeBiDiClient : IDisposable
{
    event Action<IPipeBiDiClient, string>? OnConnected;
    event Action<IPipeBiDiClient, string>? OnDisconnected;

    IEnumerable<string> RequestHandlerKeys { get; }

    bool StartClient(string pipeName, string clientKey, IFormatter? formatter = null);

    TResponse SendRequest<TRequest, TResponse>(
        string serviceKey,
        string serviceTopicRouter,
        TRequest request,
        TimeSpan timeout);

    void RegisterRequestHandler<TRequest, TResponse>(
        string topicRouter,
        Func<TRequest, TResponse> handler);
}
