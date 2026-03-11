using ParallelNumberPipeline.Models;
using System.Threading.Channels;

namespace ParallelNumberPipeline.Workers;

public sealed class GeneratorWorker
{
    private readonly int _generatorId;
    private readonly ChannelWriter<NumberMessage> _writer;
    private readonly PipelineOptions _options;
    private readonly Metrics _metrics;

    //private readonly BlockingCollection<NumberMessage> _inputQueue;
    private readonly CancellationToken _cancellationToken;
    public GeneratorWorker(
        int generatorId,
        ChannelWriter<NumberMessage> writer,
        PipelineOptions options,
        Metrics metrics)
    {
        _generatorId = generatorId;
        _writer = writer;
        _options = options;
        _metrics = metrics;
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var seed = HashCode.Combine(Environment.TickCount, _generatorId, Guid.NewGuid());
        var random = new Random(seed);

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var value = random.Next(_options.RandomMinValue, _options.RandomMaxValue + 1);
                var message = new NumberMessage(value, _generatorId);

                await _writer.WriteAsync(message, cancellationToken);
                _metrics.IncrementInputQueue();
            }
        }
        catch (OperationCanceledException)
        {
        }
    }
}
