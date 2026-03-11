using ParallelNumberPipeline.Models;
using System.Text;
using System.Threading.Channels;

namespace ParallelNumberPipeline.Workers;

public sealed class FileWriterWorker
{
    private readonly string _name;
    private readonly string _filePath;
    private readonly ChannelReader<IReadOnlyList<NumberMessage>> _reader;
    private readonly Metrics _metrics;
    private readonly bool _isPrimeWriter;

    public FileWriterWorker(
        string name,
        string filePath,
        ChannelReader<IReadOnlyList<NumberMessage>> reader,
        Metrics metrics,
        bool isPrimeWriter)
    {
        _name = name;
        _filePath = filePath;
        _reader = reader;
        _metrics = metrics;
        _isPrimeWriter = isPrimeWriter;
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(_filePath))!);

        await using var stream = new FileStream(
            _filePath,
            FileMode.Append,
            FileAccess.Write,
            FileShare.Read,
            bufferSize: 64 * 1024,
            useAsync: true);


        await using var writer = new StreamWriter(stream, Encoding.UTF8);

        await foreach (var batch in _reader.ReadAllAsync(cancellationToken))
        {
            if (_isPrimeWriter)
            {
                _metrics.DecrementInputQueue();
            }
            else
            {
                _metrics.DecrementSortedQueue();
            }

            var sb = new StringBuilder(batch.Count * 16);

            foreach (var item in batch)
            {
                sb.Append(item.Value)
                   .Append(",RNG")
                   .Append(item.GeneratorId)
                   .AppendLine();
            }

            await writer.WriteAsync(sb.ToString());
            await writer.FlushAsync(cancellationToken);

            if (_isPrimeWriter)
            {
                _metrics.AddPrimeWritten(batch.Count);
            }
            else
            {
                _metrics.AddSortedWritten(batch.Count);
            }
        }
        Console.WriteLine($"{_name} completed.");
    }
}
