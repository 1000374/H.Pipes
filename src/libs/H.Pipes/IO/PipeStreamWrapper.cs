using System.IO.Pipes;

namespace H.Pipes.IO;

/// <summary>
/// Wraps a <see cref="PipeStream"/> object to read and write .NET CLR objects.
/// </summary>
public sealed class PipeStreamWrapper : IDisposable
{
    #region Properties

    /// <summary>
    ///     Gets a value indicating whether the <see cref="BaseStream"/> object is connected or not.
    /// </summary>
    /// <returns>
    ///     <c>true</c> if the <see cref="BaseStream"/> object is connected; otherwise, <c>false</c>.
    /// </returns>
    public bool IsConnected => BaseStream.IsConnected && Reader.IsConnected;

    /// <summary>
    ///     Gets a value indicating whether the current stream supports read operations.
    /// </summary>
    /// <returns>
    ///     <c>true</c> if the stream supports read operations; otherwise, <c>false</c>.
    /// </returns>
    public bool CanRead => BaseStream.CanRead;

    /// <summary>
    ///     Gets a value indicating whether the current stream supports write operations.
    /// </summary>
    /// <returns>
    ///     <c>true</c> if the stream supports write operations; otherwise, <c>false</c>.
    /// </returns>
    public bool CanWrite => BaseStream.CanWrite;

    private PipeStream BaseStream { get; }
    private PipeStreamReader Reader { get; }
    private PipeStreamWriter Writer { get; }

    #endregion

    #region Constructors

    /// <summary>
    /// Constructs a new <c>PipeStreamWrapper</c> object that reads from and writes to the given <paramref name="stream"/>.
    /// </summary>
    /// <param name="stream">Stream to read from and write to</param>
    /// <exception cref="ArgumentNullException"></exception>
    public PipeStreamWrapper(PipeStream stream)
    {
        BaseStream = stream ?? throw new ArgumentNullException(nameof(stream));

        Reader = new PipeStreamReader(BaseStream);
        Writer = new PipeStreamWriter(BaseStream);
    }

    #endregion

    #region Public methods

    /// <summary>
    /// Reads the next object synchronously.
    /// </summary>
    public byte[]? Read(CancellationToken cancellationToken = default)
    {
        return Reader.Read(cancellationToken);
    }

    /// <summary>
    /// Writes an object synchronously.
    /// </summary>
    public void Write(byte[] buffer, CancellationToken cancellationToken = default)
    {
        Writer.Write(buffer, cancellationToken);
        Writer.WaitForPipeDrain();
    }

    /// <summary>
    /// Dispose internal <see cref="PipeStream"/>
    /// </summary>
    public void Stop()
    {
        Dispose();
    }

    #endregion

    #region IDisposable

    /// <summary>
    /// Dispose internal <see cref="PipeStream"/>
    /// </summary>
    public void Dispose()
    {
        BaseStream.Dispose();

        // This is redundant, just to avoid mistakes and follow the general logic of Dispose
        Reader.Dispose();
        Writer.Dispose();
    }

    #endregion
}
