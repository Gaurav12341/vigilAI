using System.Collections.Concurrent;
using Confluent.Kafka;
using Vigil.Dlq;
using Vigil.Dlq.Tests;
using Vigil.Orchestrator.Dlq;

namespace Vigil.Orchestrator.Tests;

/// <summary>Where a replay batch "crashes".</summary>
public enum ReplayCrash
{
    /// <summary>After the ledger marked the batch producing, before anything reached Kafka.</summary>
    BeforeProduce,

    /// <summary>After Kafka acknowledged the batch, before the ledger recorded the deliveries.</summary>
    AfterProduce,
}

/// <summary>
/// The real <see cref="DlqKafka"/>, plus crashes a test can arm per target topic and batch number.
/// A crash surfaces as a <see cref="KafkaException"/>, which fails the workflow run; the runner then
/// resumes the incident from its checkpoint, like a restarted orchestrator.
/// </summary>
public sealed class ChaosDlqKafka(DlqKafka real) : IDlqKafka
{
    private readonly ConcurrentDictionary<(string Topic, int Batch), ReplayCrash> _crashes = new();
    private readonly ConcurrentDictionary<string, int> _batches = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, int> FindCalls { get; } = new(StringComparer.Ordinal);

    public void CrashOn(string targetTopic, int batch, ReplayCrash when) => _crashes[(targetTopic, batch)] = when;

    public Task<IReadOnlyList<PartitionWatermarks>> WatermarksAsync(string topic, CancellationToken ct) => real.WatermarksAsync(topic, ct);

    public Task<IReadOnlyList<DlqMessage>> ReadAsync(string topic, IReadOnlyList<OffsetRange> ranges, int max, CancellationToken ct) => real.ReadAsync(topic, ranges, max, ct);

    public Task<IReadOnlyList<Delivered>> FindReplaysAsync(string topic, IReadOnlyDictionary<int, long> from, IReadOnlySet<string> replayIds, CancellationToken ct)
    {
        FindCalls.AddOrUpdate(topic, 1, (_, n) => n + 1);
        return real.FindReplaysAsync(topic, from, replayIds, ct);
    }

    public async Task<IReadOnlyList<Delivered>> ProduceAsync(string topic, IReadOnlyList<ReplayMessage> batch, CancellationToken ct)
    {
        var n = _batches.AddOrUpdate(topic, 1, (_, c) => c + 1);
        ReplayCrash? armed = _crashes.TryRemove((topic, n), out var crash) ? crash : null;
        if (armed == ReplayCrash.BeforeProduce)
        {
            throw new KafkaException(new Error(ErrorCode.Local_Transport, $"chaos: crash before producing batch {n}"));
        }

        var delivered = await real.ProduceAsync(topic, batch, ct);
        return armed == ReplayCrash.AfterProduce
            ? throw new KafkaException(new Error(ErrorCode.Local_Transport, $"chaos: crash after producing batch {n}"))
            : delivered;
    }
}

/// <summary>The consumer schema from the repo instead of Apicurio.</summary>
public sealed class FileSchemaSource : IConsumerSchemaSource
{
    public Task<ConsumerSchema> GetAsync(string group, string artifactId, CancellationToken ct) => DlqTestData.SchemaAsync();
}
