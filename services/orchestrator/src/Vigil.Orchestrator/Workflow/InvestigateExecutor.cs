using System.Diagnostics;
using System.Text.Json;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Extensions.Options;
using OpenTelemetry;
using Vigil.Contracts;
using Vigil.Orchestrator.Agents;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Workflow;

/// <summary>
/// Investigating: runs the agent as a long-running A2A task and mirrors its steps into the incident.
///
/// Durability (CLAUDE.md §6): the task's contextId is <c>incidentId:investigate</c>. Before sending,
/// the executor asks the agent for an existing task with that contextId, so a send that happened
/// just before a crash is re-attached, not repeated. A known task id is re-attached directly.
/// Agent steps are recorded with (incidentId, stepId) as the key, so re-reading the whole task
/// after a restart records nothing twice.
/// </summary>
public sealed partial class InvestigateExecutor(
    IncidentStore store,
    IAgentDirectory agents,
    ContractValidator contracts,
    DlqStore dlq,
    IOptions<OrchestratorOptions> options,
    TimeProvider clock,
    ILogger<InvestigateExecutor> logger) : IncidentExecutorBase<InvestigationRequested>("investigate", store)
{
    public const string StepId = "investigate";
    private const string DiagnosisArtifact = "diagnosis";
    private const string StepArtifactPrefix = "step-";
    private const string FixArtifactPrefix = "fix-";

    private static readonly IReadOnlySet<IncidentState> Handles = new HashSet<IncidentState> { IncidentState.Investigating };
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    protected override IEnumerable<Type> SentMessageTypes => [typeof(InvestigationFinished)];

    public override async ValueTask HandleAsync(InvestigationRequested message, IWorkflowContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);
        var ct = cancellationToken;
        var incident = await LoadAsync(message.IncidentId, ct);
        if (await AlreadyDoneAsync(incident, Handles, context, ct))
        {
            return;
        }

        var opts = options.Value;
        using var activity = StartStepActivity($"invoke_agent {message.Agent}", incident, ActivityKind.Client);
        activity?.SetTag("gen_ai.operation.name", "invoke_agent");
        activity?.SetTag("gen_ai.agent.name", message.Agent);
        activity?.SetTag("gen_ai.conversation.id", $"{incident.IncidentId}:{StepId}");

        var client = agents.Resolve(message.Agent);
        var contextId = $"{incident.IncidentId}:{StepId}";
        var row = await Store.EnsureAgentTaskAsync(incident.IncidentId, StepId, message.Agent, contextId, ct);

        AgentTaskSnapshot snapshot;
        try
        {
            snapshot = await AttachOrStartAsync(client, row, incident, opts, ct);
        }
        catch (Exception ex) when (ex is HttpRequestException or AgentCallException or TimeoutException)
        {
            await EscalateAsync(incident.IncidentId, $"{message.Agent} unreachable: {ex.Message}", context, ct);
            return;
        }

        activity?.SetTag("vigil.a2a.task_id", snapshot.TaskId);
        var taskPrefix = snapshot.TaskId.Length > 8 ? snapshot.TaskId[..8] : snapshot.TaskId;

        while (true)
        {
            await RecordStepsAsync(incident.IncidentId, message.Agent, taskPrefix, snapshot, ct);

            if (snapshot.IsTerminal)
            {
                await Store.UpdateAgentTaskAsync(incident.IncidentId, StepId, snapshot.TaskId, snapshot.State.ToString(), attached: false, ct);
                await FinishAsync(incident.IncidentId, message.Agent, snapshot, context, ct);
                return;
            }

            var current = await LoadAsync(incident.IncidentId, ct);
            var exhausted = BudgetExhausted(current, opts);
            if (exhausted is not null)
            {
                await TryCancelAsync(client, snapshot.TaskId, ct);
                await Store.UpdateAgentTaskAsync(incident.IncidentId, StepId, snapshot.TaskId, "Canceled", attached: false, ct);
                await EscalateAsync(incident.IncidentId, exhausted, context, ct);
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(opts.AgentPollIntervalMs), clock, ct);
            var traced = Activity.Current;
            try
            {
                // Polls stay out of the incident trace (one every 1.5 s would bury it; the send is
                // traced). Suppressing the OTel span is not enough: HttpClient still propagates
                // traceparent from Activity.Current, so detach it for the call.
                Activity.Current = null;
                using var _ = SuppressInstrumentationScope.Begin();
                snapshot = await client.GetTaskAsync(snapshot.TaskId, ct);
            }
            catch (AgentTaskNotFoundException)
            {
                // The agent lost the task (it restarted with an in-memory task store). Start over
                // under the same contextId; steps already recorded stay.
                LogTaskLost(snapshot.TaskId, incident.IncidentId);
                await Store.UpdateAgentTaskAsync(incident.IncidentId, StepId, null, "lost", attached: false, ct);
                snapshot = await StartAsync(client, contextId, incident, opts, row.AttachCount + 2, ct);
                taskPrefix = snapshot.TaskId.Length > 8 ? snapshot.TaskId[..8] : snapshot.TaskId;
            }
            catch (Exception ex) when (ex is HttpRequestException or TimeoutException)
            {
                LogPollFailed(snapshot.TaskId, ex.Message);
            }
            finally
            {
                Activity.Current = traced;
            }
        }
    }

    private async Task<AgentTaskSnapshot> AttachOrStartAsync(IAgentClient client, AgentTaskRecord row, IncidentRecord incident, OrchestratorOptions opts, CancellationToken ct)
    {
        if (row.TaskId is not null)
        {
            try
            {
                var known = await client.GetTaskAsync(row.TaskId, ct);
                await AttachedAsync(incident.IncidentId, known, "task id", ct);
                return known;
            }
            catch (AgentTaskNotFoundException)
            {
                LogTaskLost(row.TaskId, incident.IncidentId);
            }
        }

        // No saved task id: we may have crashed right after sending. Ask before sending again.
        var existing = await client.FindTaskByContextAsync(row.ContextId, ct);
        if (existing is not null)
        {
            await AttachedAsync(incident.IncidentId, existing, "contextId", ct);
            return existing;
        }

        return await StartAsync(client, row.ContextId, incident, opts, 1, ct);
    }

    private async Task AttachedAsync(string incidentId, AgentTaskSnapshot task, string how, CancellationToken ct)
    {
        await Store.UpdateAgentTaskAsync(incidentId, StepId, task.TaskId, task.State.ToString(), attached: true, ct);
        OrchestratorTelemetry.AgentTaskAttaches.Add(1);
        Activity.Current?.AddEvent(new ActivityEvent("a2a.task.reattached", tags: new ActivityTagsCollection { ["vigil.a2a.task_id"] = task.TaskId, ["vigil.a2a.reattach_by"] = how }));
        LogAttached(task.TaskId, incidentId, how);
    }

    private async Task<AgentTaskSnapshot> StartAsync(IAgentClient client, string contextId, IncidentRecord incident, OrchestratorOptions opts, int attempt, CancellationToken ct)
    {
        var remaining = (int)Math.Clamp((incident.DeadlineAt - clock.GetUtcNow()).TotalSeconds, 10, 3600);
        var budget = new InvestigationBudget
        {
            MaxToolCalls = opts.MaxToolCalls,
            MaxLlmTokens = Math.Max(1000, opts.MaxLlmTokens - incident.LlmTokensUsed),
            DeadlineSeconds = remaining,
        };
        var json = incident.Skill == Skill.Dlq ? await DlqRequestAsync(incident, budget, opts, ct) : contracts.Serialize(new InvestigationRequest
        {
            IncidentId = incident.IncidentId,
            StepId = StepId,
            Alert = new AlertContext
            {
                Name = incident.Kind,
                Labels = new Dictionary<string, string>(incident.Labels, StringComparer.Ordinal),
                Annotations = new Dictionary<string, string>(incident.Annotations, StringComparer.Ordinal),
                FirstSeen = incident.FirstSeen,
            },
            Budget = budget,
            Environment = string.Equals(opts.Environment, "full", StringComparison.OrdinalIgnoreCase)
                ? InvestigationRequestEnvironment.Full
                : InvestigationRequestEnvironment.Lite,
        });
        using var doc = JsonDocument.Parse(json);
        var task = await client.StartTaskAsync(contextId, $"{contextId}:{attempt}", doc.RootElement.Clone(), ct);
        await Store.UpdateAgentTaskAsync(incident.IncidentId, StepId, task.TaskId, task.State.ToString(), attached: false, ct);
        LogStarted(task.TaskId, incident.IncidentId);
        return task;
    }

    /// <summary>The DLQ request: topic from the incident, target and schema from the orchestrator's allow-list.</summary>
    private async Task<string> DlqRequestAsync(IncidentRecord incident, InvestigationBudget budget, OrchestratorOptions opts, CancellationToken ct)
    {
        if (!opts.DlqTopics.TryGetValue(incident.Kind, out var target))
        {
            throw new AgentCallException($"{incident.Kind} is not an allow-listed DLQ topic");
        }

        var claims = await dlq.ClaimsAsync(incident.SignalId, ct);
        return contracts.Serialize(new DlqTriageRequest
        {
            IncidentId = incident.IncidentId,
            StepId = StepId,
            DlqTopic = incident.Kind,
            TargetTopic = target,
            ConsumerSchema = new SchemaRef { Group = opts.DlqSchemaGroup, ArtifactId = target },
            SampleSize = (int)Math.Clamp(claims.Sum(c => c.Count), 1, opts.DlqSampleSize),
            Budget = budget,
            Ranges = [.. claims.Select(c => new DlqOffsetRange { Partition = c.Partition, FromOffset = checked((int)c.From), ToOffset = checked((int)c.To) })],
        });
    }

    private async Task RecordStepsAsync(string incidentId, string agent, string taskPrefix, AgentTaskSnapshot snapshot, CancellationToken ct)
    {
        foreach (var artifact in snapshot.Artifacts)
        {
            if (!artifact.ArtifactId.StartsWith(StepArtifactPrefix, StringComparison.Ordinal) || artifact.Data is not { } data)
            {
                continue;
            }

            AgentStep step;
            try
            {
                step = contracts.Parse<AgentStep>(data.GetRawText());
            }
            catch (ContractViolationException ex)
            {
                LogInvalidStep(artifact.ArtifactId, ex.Message);
                continue;
            }

            if (step.IncidentId != incidentId)
            {
                LogInvalidStep(artifact.ArtifactId, "incidentId mismatch");
                continue;
            }

            // Prefix with the task id: a re-sent task numbers its steps from 1 again.
            step.StepId = $"{agent}:{taskPrefix}:{step.StepId}";
            await Store.RecordStepAsync(step, ct);

            // A2A data travels as protobuf Values: whole numbers arrive as doubles (4000.0).
            if (artifact.Metadata.TryGetValue("llmTokens", out var tokens) && tokens.ValueKind == JsonValueKind.Number)
            {
                await Store.SetLlmTokensAsync(incidentId, (int)Math.Min(int.MaxValue, tokens.GetDouble()), ct);
            }
        }
    }

    private async Task FinishAsync(string incidentId, string agent, AgentTaskSnapshot snapshot, IWorkflowContext context, CancellationToken ct)
    {
        if (snapshot.State != AgentTaskState.Completed)
        {
            await EscalateAsync(incidentId, $"{agent} task {snapshot.State.ToString().ToUpperInvariant()}: {snapshot.StatusText ?? "no detail"}", context, ct);
            return;
        }

        var incident = await LoadAsync(incidentId, ct);
        var resultJson = incident.Skill == Skill.Dlq ? DlqResult(snapshot, out var problem) : DiagnosisResult(snapshot, out problem);
        if (resultJson is null)
        {
            await EscalateAsync(incidentId, $"{agent} {problem}", context, ct);
            return;
        }

        await context.SendMessageAsync(new InvestigationFinished(incidentId, agent, resultJson), cancellationToken: ct);
    }

    private string? DiagnosisResult(AgentTaskSnapshot snapshot, out string? problem)
    {
        var result = snapshot.Artifacts.FirstOrDefault(a => a.ArtifactId == DiagnosisArtifact)?.Data;
        if (result is null)
        {
            problem = "completed without a diagnosis";
            return null;
        }

        try
        {
            problem = null;
            return JsonSerializer.Serialize(contracts.Parse<Diagnosis>(result.Value.GetRawText()), Json);
        }
        catch (ContractViolationException ex)
        {
            problem = "returned an invalid Diagnosis: " + ex.Message;
            return null;
        }
    }

    /// <summary>Every fix-N artifact must be a valid DlqFix; the result is the JSON array of them.</summary>
    private string? DlqResult(AgentTaskSnapshot snapshot, out string? problem)
    {
        var fixes = new List<DlqFix>();
        foreach (var artifact in snapshot.Artifacts.Where(a => a.ArtifactId.StartsWith(FixArtifactPrefix, StringComparison.Ordinal)))
        {
            try
            {
                fixes.Add(contracts.Parse<DlqFix>(artifact.Data?.GetRawText() ?? "null"));
            }
            catch (ContractViolationException ex)
            {
                problem = $"returned an invalid DlqFix ({artifact.ArtifactId}): {ex.Message}";
                return null;
            }
        }

        problem = fixes.Count == 0 ? "found no failure clusters in the dead-letter sample" : null;
        return fixes.Count == 0 ? null : JsonSerializer.Serialize(fixes, Json);
    }

    private string? BudgetExhausted(IncidentRecord incident, OrchestratorOptions opts)
    {
        if (clock.GetUtcNow() > incident.DeadlineAt)
        {
            return $"wall-time budget exhausted ({opts.IncidentWallTimeSeconds}s)";
        }

        if (incident.StepsUsed >= opts.MaxStepsPerIncident)
        {
            return $"step budget exhausted ({opts.MaxStepsPerIncident} steps)";
        }

        // The agent enforces its token budget itself; this is the backstop.
        return incident.LlmTokensUsed > opts.MaxLlmTokens * 1.2
            ? $"LLM token budget exhausted ({incident.LlmTokensUsed} > {opts.MaxLlmTokens})"
            : null;
    }

    private async Task TryCancelAsync(IAgentClient client, string taskId, CancellationToken ct)
    {
        try
        {
            await client.CancelTaskAsync(taskId, ct);
        }
        catch (Exception ex) when (ex is HttpRequestException or AgentCallException or TimeoutException)
        {
            LogPollFailed(taskId, "cancel failed: " + ex.Message);
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Started A2A task {TaskId} for incident {IncidentId}")]
    private partial void LogStarted(string taskId, string incidentId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Re-attached to A2A task {TaskId} for incident {IncidentId} (by {How})")]
    private partial void LogAttached(string taskId, string incidentId, string how);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A2A task {TaskId} of incident {IncidentId} is unknown to the agent")]
    private partial void LogTaskLost(string taskId, string incidentId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Polling A2A task {TaskId} failed: {Error}")]
    private partial void LogPollFailed(string taskId, string error);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Ignoring invalid agent step artifact {ArtifactId}: {Error}")]
    private partial void LogInvalidStep(string artifactId, string error);
}
