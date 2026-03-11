using ParallelNumberPipeline;
using ParallelNumberPipeline.Models;
using ParallelNumberPipeline.Workers;
using System.Threading.Channels;

var options = new PipelineOptions();
var metrics = new Metrics();
var inputChannel = Channel.CreateBounded<NumberMessage>(new BoundedChannelOptions(options.InputQueueCapacity)
{
    SingleReader = true,
    SingleWriter = false,
    FullMode = BoundedChannelFullMode.Wait
});

var primeChannel = Channel.CreateBounded<IReadOnlyList<NumberMessage>>(new BoundedChannelOptions(options.PrimeQueueCapacity)
{
    SingleReader = true,
    SingleWriter = true,
    FullMode = BoundedChannelFullMode.Wait
});

var sortedChannel = Channel.CreateBounded<IReadOnlyList<NumberMessage>>(new BoundedChannelOptions(options.SortedQueueCapacity)
{
    SingleReader = true,
    SingleWriter = true,
    FullMode = BoundedChannelFullMode.Wait
});

var primeWriteChannel = Channel.CreateBounded<IReadOnlyList<NumberMessage>>(new BoundedChannelOptions(options.PrimeWriteQueueCapacity)
{
    SingleReader = true,
    SingleWriter = true,
    FullMode = BoundedChannelFullMode.Wait
});

using var cts = new CancellationTokenSource();

Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

var generators = new[]
{
    new GeneratorWorker(1, inputChannel.Writer, options, metrics),
    new GeneratorWorker(2, inputChannel.Writer, options, metrics),
    new GeneratorWorker(3, inputChannel.Writer, options, metrics)
};

var sorter = new SorterWorker(
    inputChannel.Reader,
    primeChannel.Writer,
    sortedChannel.Writer,
    options,
    metrics);

var primeFinder = new PrimeFinderWorker(
    primeChannel.Reader,
    primeWriteChannel.Writer,
    metrics);

var sortedWriter = new FileWriterWorker(
    "Writer B",
    options.SortedFilePath,
    sortedChannel.Reader,
    metrics,
    isPrimeWriter: false);

var primeWriter = new FileWriterWorker(
    "Writer A",
    options.PrimesFilePath,
    primeWriteChannel.Reader,
    metrics,
    isPrimeWriter: true);

var monitor = new SystemMonitorWorker(metrics, options);

var generatorTasks = generators
    .Select(x => x.RunAsync(cts.Token))
    .ToArray();

var sorterTask = sorter.RunAsync(CancellationToken.None);
var primeFinderTask = primeFinder.RunAsync(CancellationToken.None);
var sortedWriterTask = sortedWriter.RunAsync(CancellationToken.None);
var primeWriterTask = primeWriter.RunAsync(CancellationToken.None);
var monitorTask = monitor.RunAsync(cts.Token);

Console.WriteLine("System started. Press Ctrl+C to stop.");

await Task.Run(() =>
{
    while (!cts.IsCancellationRequested)
    {
        Thread.Sleep(200);
    }
});

await Task.WhenAll(generatorTasks);

inputChannel.Writer.TryComplete();

await sorterTask;
await primeFinderTask;
await Task.WhenAll(sortedWriterTask, primeWriterTask);

try
{
    await monitorTask;
}
catch (OperationCanceledException)
{
}

Console.WriteLine("Shutdown completed.");