using System.Diagnostics;

namespace ParallelNumberPipeline.Workers;

public sealed class SystemMonitorWorker
{
    private readonly Metrics _metrics;
    private readonly PipelineOptions _options;

    public SystemMonitorWorker(Metrics metrics, PipelineOptions options)
    {
        _metrics = metrics;
        _options = options;
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        long previousSorted = 0;
        long previousPrime = 0;

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(_options.MonitorInterval, cancellationToken);

                var currentSorted = _metrics.SortedWrittenCount;
                var currentPrime = _metrics.PrimeWrittenCount;

                var sortedSpeed = currentSorted - previousSorted;
                var primeSpeed = currentPrime - previousPrime;

                previousSorted = currentSorted;
                previousPrime = currentPrime;

                var memoryBytes = GC.GetTotalMemory(false);
                var workingSet = Process.GetCurrentProcess().WorkingSet64;

                Console.Clear();
                Console.WriteLine("=== Parallel Backend Monitor ===");
                Console.WriteLine($"InputQueue      : {_metrics.InputQueueCount}");
                Console.WriteLine($"PrimeQueue      : {_metrics.PrimeQueueCount}");
                Console.WriteLine($"SortedQueue     : {_metrics.SortedQueueCount}");
                Console.WriteLine($"PrimeWriteQueue : {_metrics.PrimeWriteQueueCount}");
                Console.WriteLine();
                Console.WriteLine($"Sorted written  : {currentSorted}");
                Console.WriteLine($"Prime written   : {currentPrime}");
                Console.WriteLine($"Sorted speed    : {sortedSpeed} numbers/sec");
                Console.WriteLine($"Prime speed     : {primeSpeed} numbers/sec");
                Console.WriteLine();
                Console.WriteLine($"Managed memory  : {memoryBytes / 1024.0 / 1024.0:F2} MB");
                Console.WriteLine($"Working set     : {workingSet / 1024.0 / 1024.0:F2} MB");
                Console.WriteLine();
                Console.WriteLine("Press Ctrl+C to stop...");
            }
        }
        catch (OperationCanceledException)
        {
        }
    }
}