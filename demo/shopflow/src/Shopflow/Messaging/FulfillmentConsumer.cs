using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Shopflow.Data;
using Shopflow.Faults;
using Shopflow.Telemetry;

namespace Shopflow.Messaging;

/// <summary>
/// Consumes shopflow.orders.v1 and fulfills orders. Invalid messages go to shopflow.orders.dlq
/// with the original bytes, key and headers plus x-* error headers. Offsets are committed only
/// after a message is fulfilled or dead-lettered (at-least-once; fulfillment is idempotent).
/// </summary>
public sealed partial class FulfillmentConsumer(
    IConfiguration config,
    IServiceScopeFactory scopes,
    IProducer<string, byte[]> producer,
    FaultRegistry faults,
    ShopflowMetrics metrics,
    ILogger<FulfillmentConsumer> logger) : BackgroundService
{
    public const string GroupId = "shopflow-fulfillment";

    /// <summary>Set by Vigil's executor on replayed messages (x-vigil-replay-incident).</summary>
    public const string ReplayIncidentHeader = "x-vigil-replay-incident";

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Factory.StartNew(() => RunAsync(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task RunAsync(CancellationToken ct)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = config["KAFKA_BOOTSTRAP"] ?? "localhost:9092",
            GroupId = GroupId,
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            StatisticsIntervalMs = 5000,
        };

        using var consumer = new ConsumerBuilder<string, byte[]>(consumerConfig)
            .SetStatisticsHandler((_, json) => metrics.SetConsumerLag(SumLag(json)))
            .SetErrorHandler((_, e) => LogKafkaError(logger, e.Reason))
            .Build();
        consumer.Subscribe(OrderPlacedSerializer.Topic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, byte[]>? result;
                try
                {
                    result = consumer.Consume(TimeSpan.FromSeconds(1));
                }
                catch (ConsumeException e)
                {
                    LogKafkaError(logger, e.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), ct).ConfigureAwait(false);
                    continue;
                }

                if (result is null)
                {
                    continue;
                }

                await HandleWithRetryAsync(result, ct).ConfigureAwait(false);
                consumer.Commit(result);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // shutting down
        }
        finally
        {
            consumer.Close();
        }
    }

    private async Task HandleWithRetryAsync(ConsumeResult<string, byte[]> result, CancellationToken ct)
    {
        using var activity = KafkaTracing.StartProcess(result, GroupId);
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await HandleAsync(result, ct).ConfigureAwait(false);
                return;
            }
            catch (InvalidMessageException e)
            {
                activity?.SetStatus(System.Diagnostics.ActivityStatusCode.Error, e.Message);
                activity?.SetTag("error.type", e.ErrorType);
                await DeadLetterAsync(result, e, ct).ConfigureAwait(false);
                return;
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                // Transient failure (DB, network): retry the same message; never skip it.
                LogProcessingRetry(logger, result.Message.Key, attempt, e.Message);
                await Task.Delay(TimeSpan.FromSeconds(Math.Min(30, attempt * 2)), ct).ConfigureAwait(false);
            }
        }
    }

    private async Task HandleAsync(ConsumeResult<string, byte[]> result, CancellationToken ct)
    {
        var evt = OrderPlacedSerializer.Parse(result.Message.Value);

        if (faults.IsEnabled(FaultKind.SlowDownstream))
        {
            // Simulated call to a slow warehouse service.
            await Task.Delay(faults.GetInt(FaultKind.SlowDownstream, "delayMs"), ct).ConfigureAwait(false);
        }

        await using var scope = scopes.CreateAsyncScope();
        var orders = scope.ServiceProvider.GetRequiredService<OrderRepository>();
        await orders.MarkFulfilledAsync(evt.OrderId, ct).ConfigureAwait(false);
        metrics.OrdersFulfilled.Add(1);
    }

    private async Task DeadLetterAsync(ConsumeResult<string, byte[]> result, InvalidMessageException error, CancellationToken ct)
    {
        var headers = new Headers();
        foreach (var h in result.Message.Headers)
        {
            headers.Add(h.Key, h.GetValueBytes());
        }

        void Add(string k, string v) => headers.Add(k, Encoding.UTF8.GetBytes(v));
        Add("x-error-type", error.ErrorType);
        Add("x-error-message", error.Message);
        Add("x-original-topic", result.Topic);
        Add("x-original-partition", result.Partition.Value.ToString(CultureInfo.InvariantCulture));
        Add("x-original-offset", result.Offset.Value.ToString(CultureInfo.InvariantCulture));
        Add("x-consumer-group", GroupId);
        Add("x-failed-at", DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture));

        await producer.ProduceAsync(OrderPlacedSerializer.DlqTopic,
            new Message<string, byte[]> { Key = result.Message.Key, Value = result.Message.Value, Headers = headers }, ct).ConfigureAwait(false);
        // A message Vigil replayed that fails again carries the replaying incident: its verification
        // query counts exactly these (one series per such incident, normally none).
        var tags = new TagList { { "error.type", error.ErrorType } };
        if (result.Message.Headers.TryGetLastBytes(ReplayIncidentHeader, out var incident))
        {
            tags.Add("replay_incident", Encoding.UTF8.GetString(incident));
        }

        metrics.DeadLettered.Add(1, tags);
        LogDeadLettered(logger, result.Message.Key, error.ErrorType, error.Message);
    }

    /// <summary>Sums consumer_lag over partitions in librdkafka's statistics JSON (-1 = unknown, skipped).</summary>
    internal static long SumLag(string statisticsJson)
    {
        using var doc = JsonDocument.Parse(statisticsJson);
        if (!doc.RootElement.TryGetProperty("topics", out var topics))
        {
            return 0;
        }

        long total = 0;
        foreach (var topic in topics.EnumerateObject())
        {
            foreach (var partition in topic.Value.GetProperty("partitions").EnumerateObject())
            {
                if (partition.Name == "-1")
                {
                    continue;
                }

                var lag = partition.Value.TryGetProperty("consumer_lag", out var l) ? l.GetInt64() : -1;
                if (lag > 0)
                {
                    total += lag;
                }
            }
        }

        return total;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka error: {Reason}")]
    private static partial void LogKafkaError(ILogger logger, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Processing order {OrderKey} failed (attempt {Attempt}), retrying: {Error}")]
    private static partial void LogProcessingRetry(ILogger logger, string orderKey, int attempt, string error);

    [LoggerMessage(Level = LogLevel.Error, Message = "Dead-lettered message {OrderKey}: {ErrorType}: {Error}")]
    private static partial void LogDeadLettered(ILogger logger, string orderKey, string errorType, string error);
}
