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
/// Consumes <c>vigil.decisions.v1</c> (approvals from the console, and the orchestrator's own policy
/// decisions). Each decision is validated, deduped on <c>ce_id</c> and stored in Postgres before
/// the offset is committed; then the incident is handed to the <see cref="IncidentRunner"/>, which
/// resumes the workflow halted on the approval port. The first decision for a proposal wins.
/// </summary>
public sealed partial class DecisionConsumer(
    RemediationStore store,
    IncidentRunner runner,
    ContractValidator contracts,
    IOptions<OrchestratorOptions> options,
    ILogger<DecisionConsumer> logger) : BackgroundService
{
    public const string ConsumerName = "decisions";

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Factory.StartNew(() => ConsumeLoopAsync(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task ConsumeLoopAsync(CancellationToken ct)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = options.Value.KafkaBootstrap,
            GroupId = options.Value.DecisionsConsumerGroup,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            ClientId = "vigil-orchestrator-decisions",
        };
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(Topics.Decisions);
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
        using var activity = OrchestratorTelemetry.Source.StartActivity($"process {Topics.Decisions}", ActivityKind.Consumer,
            OrchestratorTelemetry.ParentFrom(Header(message, CeHeaders.TraceParent)));
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.destination.name", Topics.Decisions);
        activity?.SetTag("messaging.message.id", ceId);

        if (ceId is null || Header(message, CeHeaders.Type) != Topics.DecisionType)
        {
            LogRejected(ceId ?? "(none)", "missing ce_id or unexpected ce_type");
            return;
        }

        ApprovalDecision decision;
        try
        {
            decision = contracts.Parse<ApprovalDecision>(message.Value);
        }
        catch (ContractViolationException ex)
        {
            LogRejected(ceId, ex.Message);
            activity?.SetStatus(ActivityStatusCode.Error, "contract violation");
            return;
        }

        var result = await store.RecordDecisionAsync(ConsumerName, ceId, decision, ct);
        activity?.SetTag("vigil.proposal.id", decision.ProposalId);
        activity?.SetTag("vigil.incident.id", result.IncidentId);
        activity?.SetTag("vigil.decision.outcome", result.Outcome.ToString());
        LogDecision(decision.ProposalId, decision.Decision, decision.By, result.Outcome);

        if (result.Outcome is DecisionOutcome.Recorded or DecisionOutcome.AlreadyDecided && result.IncidentId is not null)
        {
            runner.Enqueue(result.IncidentId);
        }
    }

    private static string? Header(Message<string, string> m, string name) =>
        m.Headers is not null && m.Headers.TryGetLastBytes(name, out var b) ? Encoding.UTF8.GetString(b) : null;

    [LoggerMessage(Level = LogLevel.Information, Message = "Decision on {ProposalId}: {Decision} by {By} ({Outcome})")]
    private partial void LogDecision(string proposalId, ApprovalDecisionDecision decision, string by, DecisionOutcome outcome);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rejected decision event {CeId}: {Reason}")]
    private partial void LogRejected(string ceId, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka consume failed: {Reason}")]
    private partial void LogConsumeFailed(string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Decision handling failed, retrying: {Error}")]
    private partial void LogHandleRetry(string error);
}
