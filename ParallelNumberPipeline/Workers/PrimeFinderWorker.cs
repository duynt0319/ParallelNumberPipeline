using ParallelNumberPipeline.Models;
using System.Threading.Channels;

namespace ParallelNumberPipeline.Workers;

public sealed class PrimeFinderWorker
{
    private readonly ChannelReader<IReadOnlyList<NumberMessage>> _reader;
    private readonly ChannelWriter<IReadOnlyList<NumberMessage>> _writer;
    private readonly Metrics _metrics;

    public PrimeFinderWorker(
        ChannelReader<IReadOnlyList<NumberMessage>> reader,
        ChannelWriter<IReadOnlyList<NumberMessage>> writer,
        Metrics metrics)
    {
        _reader = reader;
        _writer = writer;
        _metrics = metrics;
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var batch in _reader.ReadAllAsync(cancellationToken))
            {

                _metrics.DecrementPrimeQueue();

                var primes = batch.Where(x => IsPrime(x.Value)).ToArray();
                if (primes.Length == 0)
                {
                    continue;
                }
                await _writer.WriteAsync(primes, cancellationToken);
                _metrics.IncrementPrimeWriteQueue();
            }
        }
        finally
        {
            _writer.Complete();
        }
    }

    private static bool IsPrime(int number)
    {
        if (number <= 1) return false;
        if (number == 2) return true;
        if (number % 2 == 0) return false;

        var limit = (int)Math.Sqrt(number);

        for (var i = 3; i <= limit; i += 2)
        {
            if (number % i == 0)
            {
                return false;
            }
        }
        return true;
    }

}