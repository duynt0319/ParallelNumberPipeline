namespace ParallelNumberPipeline;

public sealed class Metrics
{
    private long _inputQueueCount;
    private long _primeQueueCount;
    private long _sortedQueueCount;
    private long _primeWriteQueueCount;

    private long _sortedWrittenCount;
    private long _primeWrittenCount;

    public long InputQueueCount => Interlocked.Read(ref _inputQueueCount);
    public long PrimeQueueCount => Interlocked.Read(ref _primeQueueCount);
    public long SortedQueueCount => Interlocked.Read(ref _sortedQueueCount);
    public long PrimeWriteQueueCount => Interlocked.Read(ref _primeWriteQueueCount);

    public long SortedWrittenCount => Interlocked.Read(ref _sortedWrittenCount);
    public long PrimeWrittenCount => Interlocked.Read(ref _primeWrittenCount);

    public void IncrementInputQueue() => Interlocked.Increment(ref _inputQueueCount);
    public void DecrementInputQueue() => Interlocked.Decrement(ref _inputQueueCount);

    public void IncrementPrimeQueue() => Interlocked.Increment(ref _primeQueueCount);
    public void DecrementPrimeQueue() => Interlocked.Decrement(ref _primeQueueCount);

    public void IncrementSortedQueue() => Interlocked.Increment(ref _sortedQueueCount);
    public void DecrementSortedQueue() => Interlocked.Decrement(ref _sortedQueueCount);

    public void IncrementPrimeWriteQueue() => Interlocked.Increment(ref _primeWriteQueueCount);
    public void DecrementPrimeWriteQueue() => Interlocked.Decrement(ref _primeWriteQueueCount);

    public void AddSortedWritten(long count) => Interlocked.Add(ref _sortedWrittenCount, count);
    public void AddPrimeWritten(long count) => Interlocked.Add(ref _primeWrittenCount, count);
}
