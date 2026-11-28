using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Npgsql;
using Vigil.Contracts;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Telemetry;
using Vigil.Orchestrator.Workflow;

namespace Vigil.Orchestrator.Messaging;

/// <summary>
/// Workflow side of ingest: consumes <c>vigil.signals.v1</c>, validates each Signal against its
/// contract, dedupes on <c>ce_id</c>, opens (or attaches to) an incident and hands new incidents to
/// the <see cref="IncidentRunner"/>. Offsets are committed only after the database transaction.
/// </summary>
public sealed partial class SignalConsumer(
    IncidentStore store,
    IncidentRunner runner,
    ContractValidator contracts,
    IOptions<OrchestratorOptions> options,
    ILogger<SignalConsumer> logger) : BackgroundService
{
    public const string ConsumerName = "signals";

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        // Consume() blocks; give the loop its own thread.
        Task.Factory.StartNew(() => ConsumeLoopAsync(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task ConsumeLoopAsync(CancellationToken ct)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = options.Value.KafkaBootstrap,
            GroupId = options.Value.ConsumerGroup,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            ClientId = "vigil-orchestrator-signals",
        };
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(Topics.Signals);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string>? result;
                try
                {
                    result = consumer.Consume(ct);
                }
                catch (ConsumeException ex)
                {
                    LogConsumeFailed(ex.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), ct);
                    continue;
                }

                if (result?.Message is null)
                {
                    continue;
                }

                while (true)
                {
                    try
                    {
                        await HandleAsync(result.Message, ct);
                        break;
                    }
                    catch (NpgsqlException ex)
                    {
                        // Database down: retry the same message, never skip it.
                        LogHandleRetry(ex.Message);
                        await Task.Delay(TimeSpan.FromSeconds(2), ct);
                    }
                }

                consumer.Commit(result);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        finally
        {
            consumer.Close();
        }
    }

    internal async Task HandleAsync(Message<string, string> message, CancellationToken ct)
    {
        var ceId = Header(message, CeHeaders.Id);
        using var activity = OrchestratorTelemetry.Source.StartActivity($"process {Topics.Signals}", ActivityKind.Consumer,
            OrchestratorTelemetry.ParentFrom(Header(message, CeHeaders.TraceParent)));
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.destination.name", Topics.Signals);
        activity?.SetTag("messaging.message.id", ceId);

        if (ceId is null || Header(message, CeHeaders.Type) != Topics.SignalType)
        {
            LogRejected(ceId ?? "(none)", "missing ce_id or unexpected ce_type");
            return;
        }

        Signal signal;
        try
        {
            signal = contracts.Parse<Signal>(message.Value);
        }
        catch (ContractViolationException ex)
        {
            LogRejected(ceId, ex.Message);
            activity?.SetStatus(ActivityStatusCode.Error, "contract violation");
            return;
        }

        var skill = signal.Source == SignalSource.DlqWatcher ? Skill.Dlq : Skill.Rca;
        var result = await store.OpenIncidentAsync(ConsumerName, ceId, signal, skill,
            TimeSpan.FromSeconds(options.Value.IncidentWallTimeSeconds), OrchestratorTelemetry.CurrentTraceParent(), ct);
        activity?.SetTag("vigil.incident.id", result.IncidentId);
        activity?.SetTag("vigil.signal.outcome", result.Outcome.ToString());
        LogSignal(signal.SignalId, result.Outcome, result.IncidentId ?? "-");

        if (result.Outcome == OpenIncidentOutcome.Opened)
        {
            runner.Enqueue(result.IncidentId!);
        }
    }

    private static string? Header(Message<string, string> m, string name) =>
        m.Headers is not null && m.Headers.TryGetLastBytes(name, out var b) ? Encoding.UTF8.GetString(b) : null;

    [LoggerMessage(Level = LogLevel.Information, Message = "Signal {SignalId}: {Outcome} (incident {IncidentId})")]
    private partial void LogSignal(string signalId, OpenIncidentOutcome outcome, string incidentId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rejected signal event {CeId}: {Reason}")]
    private partial void LogRejected(string ceId, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka consume failed: {Reason}")]
    private partial void LogConsumeFailed(string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Signal handling failed, retrying: {Error}")]
    private partial void LogHandleRetry(string error);
}
