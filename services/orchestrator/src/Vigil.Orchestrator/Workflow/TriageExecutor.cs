using Microsoft.Agents.AI.Workflows;
using Vigil.Contracts;
using Vigil.Orchestrator.Agents;
using Vigil.Orchestrator.Persistence;

namespace Vigil.Orchestrator.Workflow;

/// <summary>Detected → Triaging → Investigating: routes the incident to the agent for its skill.</summary>
public sealed class TriageExecutor(IncidentStore store) : IncidentExecutorBase<IncidentStarted>("triage", store)
{
    private static readonly IReadOnlySet<IncidentState> Handles = new HashSet<IncidentState>
    {
        IncidentState.Detected, IncidentState.Triaging, IncidentState.Investigating,
    };

    protected override IEnumerable<Type> SentMessageTypes => [typeof(InvestigationRequested)];

    public override async ValueTask HandleAsync(IncidentStarted message, IWorkflowContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);
        var incident = await LoadAsync(message.IncidentId, cancellationToken);
        if (await AlreadyDoneAsync(incident, Handles, context, cancellationToken))
        {
            return;
        }

        using var activity = StartStepActivity("incident.triage", incident);
        await Store.TransitionAsync(incident.IncidentId, new HashSet<IncidentState> { IncidentState.Detected }, IncidentState.Triaging, "triage started", cancellationToken);

        var agent = incident.Skill switch
        {
            Skill.Rca => AgentDirectory.RcaAgent,
            Skill.Dlq => AgentDirectory.DlqAgent,
            _ => null,
        };
        if (agent is null)
        {
            // perf-agent arrives in Phase 6.
            await EscalateAsync(incident.IncidentId, $"no agent is available for skill '{IncidentStore.Wire(incident.Skill)}' yet", context, cancellationToken);
            return;
        }

        var labels = string.Join(", ", incident.Labels.Where(kv => kv.Key != "alertname").OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}={kv.Value}"));
        await RecordOrchestratorStepAsync(incident.IncidentId, "orch:triage", AgentStepKind.Thought, incident.Skill == Skill.Dlq
            ? $"Dead-letter messages in {incident.Kind} ({labels}) routed to {agent} for DLQ triage."
            : $"Alert {incident.Kind} ({labels}) routed to {agent} for root-cause analysis.", cancellationToken);
        await Store.TransitionAsync(incident.IncidentId, new HashSet<IncidentState> { IncidentState.Triaging }, IncidentState.Investigating, "routed to " + agent, cancellationToken);
        await context.SendMessageAsync(new InvestigationRequested(incident.IncidentId, agent), cancellationToken: cancellationToken);
    }
}
