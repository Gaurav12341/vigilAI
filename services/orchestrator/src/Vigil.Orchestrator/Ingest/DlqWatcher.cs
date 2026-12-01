using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Npgsql;
using Vigil.Orchestrator.Dlq;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Ingest;

/// <summary>
/// Ingest for the DLQ skill: polls the end offsets of the allow-listed dead-letter topics. When no
/// new message has arrived for <see cref="OrchestratorOptions.DlqSettleSeconds"/> (a burst ended, so
/// it becomes one incident), or the batch bound or <see cref="MaxWait"/> is reached, and no DLQ
/// incident for the topic is open, it claims the new offset
/// ranges and emits a <c>dlq_watcher</c> Signal, in one transaction. Claimed ranges belong to that
/// incident; the next incident starts where they end. It never reads payloads or commits offsets.
/// </summary>
public sealed partial class DlqWatcher(
    IDlqKafka kafka,
    DlqStore dlq,
    IncidentStore store,
    IOptions<OrchestratorOptions> options,
    TimeProvider clock,
    ILogger<DlqWatcher> logger) : BackgroundService
{
    public const string Source = "dlq_watcher";

    /// <summary>A steady trickle still becomes an incident after this long.</summary>
    public static readonly TimeSpan MaxWait = TimeSpan.FromMinutes(5);

    private readonly Dictionary<string, (DateTimeOffset Since, DateTimeOffset LastGrowth, long Total)> _pending = new(StringComparer.Ordinal);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!options.Value.DlqWatcherEnabled)
        {
            return;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            foreach (var (topic, target) in options.Value.DlqTopics)
            {
                try
                {
                    await TickAsync(topic, target, stoppingToken);
                }
                catch (Exception ex) when (ex is KafkaException or NpgsqlException or InvalidOperationException or TimeoutException)
                {
                    LogTickFailed(topic, ex.Message);
                }
            }

            await Task.Delay(TimeSpan.FromSeconds(options.Value.DlqWatchIntervalSeconds), clock, stoppingToken);
        }
    }

    /// <summary>One look at one DLQ topic. Returns the accepted signal id, if it opened one.</summary>
    internal async Task<string?> TickAsync(string topic, string target, CancellationToken ct)
    {
        var watermarks = await kafka.WatermarksAsync(topic, ct);
        var claimed = await dlq.ClaimedThroughAsync(topic, ct);
        foreach (var w in watermarks.Where(w => !claimed.ContainsKey(w.Partition)))
        {
            var start = options.Value.DlqStartFrom == "earliest" ? w.Low : w.High;
            await dlq.InitWatchAsync(topic, w.Partition, start, ct);
            claimed[w.Partition] = start;
        }

        var max = options.Value.MaxReplayMessages;
        var ranges = new List<OffsetRange>();
        foreach (var w in watermarks)
        {
            var from = Math.Max(claimed[w.Partition], w.Low); // retention may have deleted the oldest
            var room = max - (int)ranges.Sum(r => r.Count);
            if (w.High > from && room > 0)
            {
                ranges.Add(new OffsetRange(w.Partition, claimed[w.Partition], Math.Min(w.High, from + room)));
            }
        }

        if (ranges.Count == 0)
        {
            _pending.Remove(topic);
            return null;
        }

        var now = clock.GetUtcNow();
        var total = ranges.Sum(r => r.Count);
        var seen = _pending.TryGetValue(topic, out var p) ? p : (Since: now, LastGrowth: now, Total: 0L);
        if (total != seen.Total)
        {
            seen = (seen.Since, now, total);
        }

        _pending[topic] = seen;
        var since = seen.Since;
        var quiet = now - seen.LastGrowth >= TimeSpan.FromSeconds(options.Value.DlqSettleSeconds);
        if (!quiet && total < max && now - since < MaxWait)
        {
            return null; // the burst is still going
        }

        var fingerprint = Fingerprint(topic);
        if (await dlq.HasOpenIncidentAsync(fingerprint, ct))
        {
            return null; // the open incident finishes first; these messages wait for the next one
        }

        using var activity = OrchestratorTelemetry.Source.StartActivity("dlq.watch.claim", ActivityKind.Producer);
        activity?.SetTag("messaging.destination.name", topic);
        activity?.SetTag("vigil.dlq.messages", total);
        var rangesText = string.Join(",", ranges);
        var signal = new SignalRecord(
            SignalId(topic, ranges), fingerprint, Source, topic,
            new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["alertname"] = "DeadLetterMessages",
                ["topic"] = topic,
                ["target_topic"] = target,
                ["ranges"] = rangesText,
                ["messages"] = total.ToString(CultureInfo.InvariantCulture),
            },
            new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["summary"] = string.Create(CultureInfo.InvariantCulture, $"{total} new message(s) in dead-letter topic {topic}"),
            },
            since);

        var accepted = await store.AcceptSignalAsync(signal, TimeSpan.FromSeconds(options.Value.SignalDedupeWindowSeconds), OrchestratorTelemetry.CurrentTraceParent(), ct,
            (conn, tx, c) => DlqStore.ClaimInTransactionAsync(conn, tx, signal.SignalId, topic, ranges, c));
        if (!accepted)
        {
            return null;
        }

        _pending.Remove(topic);
        OrchestratorTelemetry.SignalsAccepted.Add(1);
        LogClaimed(signal.SignalId, topic, rangesText, total);
        return signal.SignalId;
    }

    /// <summary>One fingerprint per DLQ topic: at most one open DLQ incident per topic.</summary>
    public static string Fingerprint(string topic) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes($"{Source}\n{topic}")))[..16];

    /// <summary>Deterministic per claim: the same ranges always give the same signal id.</summary>
    public static string SignalId(string topic, IReadOnlyList<OffsetRange> ranges) =>
        "sig-" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(topic + "|" + string.Join(",", ranges))))[..20];

    [LoggerMessage(Level = LogLevel.Information, Message = "Claimed DLQ messages {Ranges} of {Topic} ({Count}) as signal {SignalId}")]
    private partial void LogClaimed(string signalId, string topic, string ranges, long count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "DLQ watch of {Topic} failed: {Error}")]
    private partial void LogTickFailed(string topic, string error);
}
