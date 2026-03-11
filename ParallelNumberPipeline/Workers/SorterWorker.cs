using ParallelNumberPipeline.Models;
using System.Threading.Channels;

namespace ParallelNumberPipeline.Workers;

public sealed class SorterWorker
{
    private readonly ChannelReader<NumberMessage> _inputReader;
    private readonly ChannelWriter<IReadOnlyList<NumberMessage>> _primeWriter;
    private readonly ChannelWriter<IReadOnlyList<NumberMessage>> _sortedWriter;
    private readonly PipelineOptions _options;
    private readonly Metrics _metrics;

    public SorterWorker(
        ChannelReader<NumberMessage> inputReader,
        ChannelWriter<IReadOnlyList<NumberMessage>> primeWriter,
        ChannelWriter<IReadOnlyList<NumberMessage>> sortedWriter,
        PipelineOptions options,
        Metrics metrics)
    {
        _inputReader = inputReader;
        _primeWriter = primeWriter;
        _sortedWriter = sortedWriter;
        _options = options;
        _metrics = metrics;
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var buffer = new List<NumberMessage>(_options.SortBatchSize);

        try
        {
            await foreach (var item in _inputReader.ReadAllAsync(cancellationToken))
            {
                _metrics.DecrementInputQueue();
                buffer.Add(item);
                if (buffer.Count >= _options.SortBatchSize)
                {
                    await FlushBatchAsync(buffer, cancellationToken);
                }
            }

            if (buffer.Count > 0)
            {
                await FlushBatchAsync(buffer, cancellationToken);
            }
        }
        finally
        {
            _primeWriter.Complete();
            _sortedWriter.Complete();
        }
    }

    private async Task FlushBatchAsync(List<NumberMessage> buffer, CancellationToken cancellation)
    {
        var sorted = buffer.OrderBy(x => x.Value).ToArray();

        var batchForPrime = sorted.ToArray();
        var batchForSortedFile = sorted.ToArray();

        await _primeWriter.WriteAsync(batchForPrime, cancellation);
        _metrics.IncrementPrimeQueue();

        await _sortedWriter.WriteAsync(batchForSortedFile, cancellation);
        _metrics.IncrementSortedQueue();

        buffer.Clear();
    }
}
