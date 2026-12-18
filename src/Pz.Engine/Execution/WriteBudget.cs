using Pz.Core.Validation;

namespace Pz.Engine.Execution;

/// <summary>The most a run may write, summed over every sink of the run (policy <c>budgets.max_rows_written</c> /
/// <c>max_bytes_written</c>). A sink that writes batch by batch asks before each batch, so a transactional sink is
/// aborted before the batch that would cross the cap and nothing past the cap commits. A sink that writes natively or
/// spools is only counted after its write: the cap fails that node, but the write has happened. Never an estimate: the
/// totals are what the run actually handed to sinks.</summary>
public sealed class WriteBudget(long? maxRows, long? maxBytes)
{
    private readonly object _gate = new();
    private long _rows;
    private long _bytes;

    /// <summary>Rows reserved so far.</summary>
    public long Rows { get { lock (_gate) { return _rows; } } }

    /// <summary>Counts <paramref name="rows"/> and <paramref name="bytes"/> against the cap for <paramref name="output"/>,
    /// or throws <see cref="CodedNodeFailureException"/> (PZ0624) without counting them.</summary>
    public void Reserve(long rows, long bytes, string output)
    {
        lock (_gate)
        {
            if (maxRows is { } cap && _rows + rows > cap)
            {
                throw Exceeded(output, $"max_rows_written {cap} (the run would have written {_rows + rows} rows)");
            }

            if (maxBytes is { } byteCap && _bytes + bytes > byteCap)
            {
                throw Exceeded(output, $"max_bytes_written {byteCap} (the run would have written about {_bytes + bytes} bytes)");
            }

            _rows += rows;
            _bytes += bytes;
        }
    }

    private static CodedNodeFailureException Exceeded(string output, string detail) => new(new PzError(
        PzErrorCode.PolicyBudgetExceeded,
        $"output '{output}': the run's write budget is exceeded: {detail}.", null, null,
        "narrow the selection, raise the budget in policy.yml, or run with --sandbox"));
}
