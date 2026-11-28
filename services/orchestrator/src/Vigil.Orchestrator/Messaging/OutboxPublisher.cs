using System.Diagnostics;
using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Npgsql;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Messaging;

/// <summary>
/// Publishes outbox rows to Kafka in insertion order (per key order is preserved), as CloudEvents
/// in binary content mode, then marks them published. At-least-once: a crash between produce and
/// mark re-publishes, and consumers dedupe on <c>ce_id</c> (= outbox event_id).
/// <c>FOR UPDATE SKIP LOCKED</c> lets several replicas share the outbox.
/// </summary>
public sealed partial class OutboxPublisher(NpgsqlDataSource db, IOptions<OrchestratorOptions> options, ILogger<OutboxPublisher> logger) : BackgroundService
{
    private const int BatchSize = 100;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = options.Value.KafkaBootstrap,
            EnableIdempotence = true,
            Acks = Acks.All,
            LingerMs = 5,
            ClientId = "vigil-orchestrator-outbox",
        };
        using var producer = new ProducerBuilder<string, string>(config).Build();
        var delay = TimeSpan.FromMilliseconds(options.Value.OutboxPollIntervalMs);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var published = await PublishBatchAsync(producer, stoppingToken);
                if (published < BatchSize)
                {
                    await Task.Delay(delay, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is KafkaException or NpgsqlException)
            {
                LogPublishFailed(ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        producer.Flush(TimeSpan.FromSeconds(5));
    }

    internal async Task<int> PublishBatchAsync(IProducer<string, string> producer, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var rows = new List<(long Id, string EventId, string Topic, string Key, string Type, string? Subject, string Payload, string? TraceParent, DateTime CreatedAt)>();
        await using (var cmd = new NpgsqlCommand(
            "SELECT id, event_id, topic, message_key, ce_type, ce_subject, payload, traceparent, created_at FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT @n FOR UPDATE SKIP LOCKED", conn, tx))
        {
            cmd.Parameters.AddWithValue("n", BatchSize);
            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                rows.Add((r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetString(4),
                    r.IsDBNull(5) ? null : r.GetString(5), r.GetString(6), r.IsDBNull(7) ? null : r.GetString(7), r.GetDateTime(8)));
            }
        }

        if (rows.Count == 0)
        {
            return 0;
        }

        foreach (var row in rows)
        {
            using var activity = OrchestratorTelemetry.Source.StartActivity($"send {row.Topic}", ActivityKind.Producer, OrchestratorTelemetry.ParentFrom(row.TraceParent));
            activity?.SetTag("messaging.system", "kafka");
            activity?.SetTag("messaging.operation.type", "send");
            activity?.SetTag("messaging.destination.name", row.Topic);
            activity?.SetTag("messaging.message.id", row.EventId);
            activity?.SetTag("messaging.kafka.message.key", row.Key);

            var headers = new Headers
            {
                { CeHeaders.SpecVersion, Encoding.UTF8.GetBytes("1.0") },
                { CeHeaders.Id, Encoding.UTF8.GetBytes(row.EventId) },
                { CeHeaders.Source, Encoding.UTF8.GetBytes(Topics.Source) },
                { CeHeaders.Type, Encoding.UTF8.GetBytes(row.Type) },
                { CeHeaders.Time, Encoding.UTF8.GetBytes(DateTime.SpecifyKind(row.CreatedAt, DateTimeKind.Utc).ToString("O", CultureInfo.InvariantCulture)) },
                { CeHeaders.ContentType, Encoding.UTF8.GetBytes("application/json") },
            };
            if (row.Subject is not null)
            {
                headers.Add(CeHeaders.Subject, Encoding.UTF8.GetBytes(row.Subject));
            }

            var traceParent = activity is not null ? OrchestratorTelemetry.TraceParentOf(activity) : row.TraceParent;
            if (traceParent is not null)
            {
                headers.Add(CeHeaders.TraceParent, Encoding.UTF8.GetBytes(traceParent));
            }

            await producer.ProduceAsync(row.Topic, new Message<string, string> { Key = row.Key, Value = row.Payload, Headers = headers }, ct);
        }

        await using (var mark = new NpgsqlCommand("UPDATE outbox SET published_at = now() WHERE id = ANY(@ids)", conn, tx))
        {
            mark.Parameters.AddWithValue("ids", rows.Select(r => r.Id).ToArray());
            await mark.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return rows.Count;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Outbox publish failed, retrying: {Error}")]
    private partial void LogPublishFailed(string error);
}
