namespace ParallelNumberPipeline;

//public sealed class PipelineOptions
//{
//    public int SortBatchSize { get; init; } = 1000;

//    public int InputQueueCapacity { get; init; } = 50_000;

//    public int SortedQueueCapacity { get; init; } = 200;

//    public int PrimeQueueCapacity { get; init; } = 200;

//    public int PrimeWriteQueueCapacity { get; init; } = 200;

//    public int RandomMinValue { get; init; } = 1;

//    public int RandomMaxValue { get; init; } = 1_000_000;

//    public string SortedFilePath { get; init; } = "sorted.txt";

//    public string PrimesFilePath { get; init; } = "primes.txt";

//    public TimeSpan MonitorInterval { get; init; } = TimeSpan.FromSeconds(1);
//}

public sealed class PipelineOptions
{
    public int SortBatchSize { get; init; } = 10;

    public int InputQueueCapacity { get; init; } = 30;

    public int SortedQueueCapacity { get; init; } = 5;

    public int PrimeQueueCapacity { get; init; } = 5;

    public int PrimeWriteQueueCapacity { get; init; } = 5;

    public int RandomMinValue { get; init; } = 1;

    public int RandomMaxValue { get; init; } = 100;

    public string SortedFilePath { get; init; } = "sorted.txt";

    public string PrimesFilePath { get; init; } = "primes.txt";

    public TimeSpan MonitorInterval { get; init; } = TimeSpan.FromSeconds(1);
}