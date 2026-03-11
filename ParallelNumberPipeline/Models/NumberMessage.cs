namespace ParallelNumberPipeline.Models;

/// <summary>
/// Represents a generated number and its originating generator.
/// </summary>
public sealed record NumberMessage(int Value, int GeneratorId);