using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Vigil.Dlq;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Dlq;

public sealed record PartitionWatermarks(int Partition, long Low, long High);

/// <summary>Offsets [From, To) of one partition.</summary>
public sealed record OffsetRange(int Partition, long From, long To)
{
    public long Count => Math.Max(0, To - From);

    public override string ToString() => FormattableString.Invariant($"{Partition}:{From}-{To}");
}

/// <summary>A message the executor replays: the fixed payload, the original key, cleaned headers.</summary>
public sealed record ReplayMessage(string ReplayId, string? Key, IReadOnlyDictionary<string, string> Headers, string Payload);

public sealed record Delivered(string ReplayId, int Partition, long Offset);

/// <summary>
/// The Kafka operations of the DLQ skill: watermarks (watcher), bounded reads of claimed DLQ ranges
/// and the replay writes (executor). Reads never join a consumer group or commit offsets.
/// </summary>
public interface IDlqKafka
{
    Task<IReadOnlyList<PartitionWatermarks>> WatermarksAsync(string topic, CancellationToken ct);

    Task<IReadOnlyList<DlqMessage>> ReadAsync(string topic, IReadOnlyList<OffsetRange> ranges, int max, CancellationToken ct);

    /// <summary>Produces the batch (idempotent producer, acks=all) and returns where each message landed.</summary>
    Task<IReadOnlyList<Delivered>> ProduceAsync(string topic, IReadOnlyList<ReplayMessage> batch, CancellationToken ct);

    /// <summary>Scans <paramref name="topic"/> from <paramref name="from"/> (per partition) to its end for messages carrying one of <paramref name="replayIds"/>.</summary>
    Task<IReadOnlyList<Delivered>> FindReplaysAsync(string topic, IReadOnlyDictionary<int, long> from, IReadOnlySet<string> replayIds, CancellationToken ct);
}

public sealed class DlqKafka(IOptions<OrchestratorOptions> options) : IDlqKafka, IDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private readonly Lazy<IProducer<string, byte[]>> _producer = new(() => new ProducerBuilder<string, byte[]>(new ProducerConfig
    {
        BootstrapServers = options.Value.KafkaBootstrap,
        ClientId = "vigil-orchestrator-replay",
        EnableIdempotence = true,
        Acks = Acks.All,
        LingerMs = 5,
    }).Build());

    public void Dispose()
    {
        if (_producer.IsValueCreated)
        {
            _producer.Value.Flush(TimeSpan.FromSeconds(5));
            _producer.Value.Dispose();
        }
    }

    public Task<IReadOnlyList<PartitionWatermarks>> WatermarksAsync(string topic, CancellationToken ct) => Task.Run(() =>
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = options.Value.KafkaBootstrap }).Build();
        var meta = admin.GetMetadata(topic, Timeout).Topics.SingleOrDefault(t => t.Topic == topic);
        if (meta is null || meta.Error.IsError)
        {
            throw new KafkaException(meta?.Error ?? new Error(ErrorCode.UnknownTopicOrPart, $"topic {topic} not found"));
        }

        using var consumer = Reader();
        return (IReadOnlyList<PartitionWatermarks>)[.. meta.Partitions.OrderBy(p => p.PartitionId).Select(p =>
        {
            var w = consumer.QueryWatermarkOffsets(new TopicPartition(topic, p.PartitionId), Timeout);
            return new PartitionWatermarks(p.PartitionId, w.Low.Value, w.High.Value);
        })];
    }, ct);

    public Task<IReadOnlyList<DlqMessage>> ReadAsync(string topic, IReadOnlyList<OffsetRange> ranges, int max, CancellationToken ct) => Task.Run(() =>
    {
        var result = new List<DlqMessage>();
        Scan(topic, ranges.Where(r => r.Count > 0).ToDictionary(r => r.Partition, r => (r.From, r.To)), m =>
        {
            result.Add(ToDlqMessage(m));
            return result.Count < max;
        }, ct);
        return (IReadOnlyList<DlqMessage>)result;
    }, ct);

    public Task<IReadOnlyList<Delivered>> FindReplaysAsync(string topic, IReadOnlyDictionary<int, long> from, IReadOnlySet<string> replayIds, CancellationToken ct) => Task.Run(async () =>
    {
        var ends = (await WatermarksAsync(topic, ct)).ToDictionary(w => w.Partition, w => w.High);
        var found = new List<Delivered>();
        var ranges = from.Where(kv => ends.TryGetValue(kv.Key, out var end) && end > kv.Value).ToDictionary(kv => kv.Key, kv => (kv.Value, ends[kv.Key]));
        Scan(topic, ranges, m =>
        {
            if (m.Message.Headers?.TryGetLastBytes(DlqHeaders.ReplayId, out var id) == true && replayIds.Contains(Encoding.UTF8.GetString(id)))
            {
                found.Add(new Delivered(Encoding.UTF8.GetString(id), m.Partition.Value, m.Offset.Value));
            }

            return true;
        }, ct);
        return (IReadOnlyList<Delivered>)found;
    }, ct);

    public async Task<IReadOnlyList<Delivered>> ProduceAsync(string topic, IReadOnlyList<ReplayMessage> batch, CancellationToken ct)
    {
        var producer = _producer.Value;
        var sends = batch.Select(async m =>
        {
            var headers = new Headers();
            foreach (var (k, v) in m.Headers)
            {
                headers.Add(k, Encoding.UTF8.GetBytes(v));
            }

            var r = await producer.ProduceAsync(topic, new Message<string, byte[]> { Key = m.Key!, Value = Encoding.UTF8.GetBytes(m.Payload), Headers = headers }, ct);
            return new Delivered(m.ReplayId, r.Partition.Value, r.Offset.Value);
        }).ToList();
        return await Task.WhenAll(sends);
    }

    /// <summary>Reads each partition's [from, to) and stops early when <paramref name="onMessage"/> returns false.</summary>
    private void Scan(string topic, Dictionary<int, (long From, long To)> ranges, Func<ConsumeResult<string, byte[]>, bool> onMessage, CancellationToken ct)
    {
        if (ranges.Count == 0)
        {
            return;
        }

        using var consumer = Reader();
        consumer.Assign(ranges.Select(kv => new TopicPartitionOffset(topic, kv.Key, kv.Value.From)));
        var open = new HashSet<int>(ranges.Keys);
        var deadline = Stopwatch.StartNew();
        while (open.Count > 0 && deadline.Elapsed < TimeSpan.FromSeconds(60))
        {
            ct.ThrowIfCancellationRequested();
            var m = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (m is null)
            {
                continue;
            }

            var p = m.Partition.Value;
            if (m.IsPartitionEOF || m.Offset.Value >= ranges[p].To)
            {
                open.Remove(p);
                consumer.Pause([m.TopicPartition]);
                continue;
            }

            if (!onMessage(m))
            {
                return;
            }

            if (m.Offset.Value + 1 >= ranges[p].To)
            {
                open.Remove(p);
                consumer.Pause([m.TopicPartition]);
            }
        }

        if (open.Count > 0)
        {
            throw new TimeoutException($"reading {topic} partitions {string.Join(",", open)} did not finish in 60s");
        }
    }

    private IConsumer<string, byte[]> Reader() => new ConsumerBuilder<string, byte[]>(new ConsumerConfig
    {
        BootstrapServers = options.Value.KafkaBootstrap,
        // Required by the client, never used: the reader only assigns partitions, never subscribes or commits.
        GroupId = "vigil-orchestrator-dlq-reader",
        EnableAutoCommit = false,
        EnableAutoOffsetStore = false,
        EnablePartitionEof = true,
        AutoOffsetReset = AutoOffsetReset.Earliest,
        ClientId = "vigil-orchestrator-dlq-reader",
    }).Build();

    private static DlqMessage ToDlqMessage(ConsumeResult<string, byte[]> m)
    {
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var h in m.Message.Headers ?? [])
        {
            headers[h.Key] = Encoding.UTF8.GetString(h.GetValueBytes());
        }

        return new DlqMessage(m.Partition.Value, m.Offset.Value, m.Message.Key, headers, m.Message.Value is null ? null : Encoding.UTF8.GetString(m.Message.Value));
    }

    /// <summary>Headers for a replayed copy: shopflow's x-* error headers dropped, Vigil's replay headers and the current trace added.</summary>
    public static Dictionary<string, string> ReplayHeaders(DlqMessage original, string replayId, string incidentId)
    {
        ArgumentNullException.ThrowIfNull(original);
        var headers = original.Headers
            .Where(h => !DlqHeaders.IsDeadLetterHeader(h.Key) && h.Key is not ("traceparent" or "tracestate"))
            .ToDictionary(h => h.Key, h => h.Value, StringComparer.Ordinal);
        headers[DlqHeaders.ReplayId] = replayId;
        headers[DlqHeaders.ReplayIncident] = incidentId;
        if (OrchestratorTelemetry.CurrentTraceParent() is { } tp)
        {
            headers["traceparent"] = tp; // shopflow's consume span joins the incident trace
        }

        return headers;
    }
}
