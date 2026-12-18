using System.Globalization;
using System.Text;

namespace Pz.Lsp;

/// <summary>The stream is not a sequence of LSP base-protocol frames (no usable Content-Length, a
/// truncated frame): nothing after it can be trusted, so the server stops.</summary>
public sealed class LspProtocolException(string message) : Exception(message);

/// <summary>Reads <c>Content-Length</c>-framed messages (LSP 3.17 base protocol) from a stream. A frame may
/// arrive in any number of reads and one read may hold several frames.</summary>
public sealed class LspFrameReader(Stream input)
{
    private const int MaxHeaderBytes = 8 * 1024;
    private const int MaxBodyBytes = 64 * 1024 * 1024;
    private readonly byte[] _buffer = new byte[16 * 1024];
    private int _start;
    private int _end;

    /// <summary>The next frame's body, or null at end of input between frames.</summary>
    public async ValueTask<byte[]?> ReadAsync(CancellationToken ct)
    {
        var length = -1;
        var header = new StringBuilder();
        var any = false;
        while (true)
        {
            var b = await ReadByteAsync(ct).ConfigureAwait(false);
            if (b < 0)
            {
                return any ? throw new LspProtocolException("the input ended inside a frame header") : null;
            }

            any = true;
            if (b != '\n')
            {
                header.Append((char)b);
                if (header.Length > MaxHeaderBytes)
                {
                    throw new LspProtocolException("a frame header is longer than 8 KiB");
                }

                continue;
            }

            var line = header.ToString().TrimEnd('\r');
            header.Clear();
            if (line.Length == 0)
            {
                break;
            }

            var colon = line.IndexOf(':', StringComparison.Ordinal);
            if (colon > 0 && line[..colon].Trim().Equals("Content-Length", StringComparison.OrdinalIgnoreCase))
            {
                if (!int.TryParse(line[(colon + 1)..].Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out length)
                    || length > MaxBodyBytes)
                {
                    throw new LspProtocolException($"unusable Content-Length header '{line}'");
                }
            }
        }

        if (length < 0)
        {
            throw new LspProtocolException("a frame has no Content-Length header");
        }

        var body = new byte[length];
        var filled = 0;
        while (filled < length)
        {
            if (_start == _end && !await FillAsync(ct).ConfigureAwait(false))
            {
                throw new LspProtocolException("the input ended inside a frame body");
            }

            var n = Math.Min(length - filled, _end - _start);
            Buffer.BlockCopy(_buffer, _start, body, filled, n);
            _start += n;
            filled += n;
        }

        return body;
    }

    private async ValueTask<int> ReadByteAsync(CancellationToken ct)
    {
        if (_start == _end && !await FillAsync(ct).ConfigureAwait(false))
        {
            return -1;
        }

        return _buffer[_start++];
    }

    private async ValueTask<bool> FillAsync(CancellationToken ct)
    {
        _start = 0;
        _end = await input.ReadAsync(_buffer, ct).ConfigureAwait(false);
        return _end > 0;
    }
}

/// <summary>Writes frames; one at a time, so a background publisher and the request loop never interleave
/// the bytes of two messages.</summary>
public sealed class LspFrameWriter(Stream output)
{
    private readonly SemaphoreSlim _gate = new(1, 1);

    public async Task WriteAsync(ReadOnlyMemory<byte> body, CancellationToken ct = default)
    {
        var header = Encoding.ASCII.GetBytes($"Content-Length: {body.Length}\r\n\r\n");
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await output.WriteAsync(header, ct).ConfigureAwait(false);
            await output.WriteAsync(body, ct).ConfigureAwait(false);
            await output.FlushAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }
}
