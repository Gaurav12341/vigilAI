using System.Diagnostics;
using Microsoft.Agents.AI.Workflows;
using Vigil.Contracts;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Workflow;

/// <summary>
/// Shared plumbing for incident workflow executors. Executors are deterministic and idempotent:
/// each one re-reads the incident from Postgres, skips work that is already recorded, and only
/// then acts. That is what makes "resume from the last checkpoint" safe when a superstep is
/// replayed after a crash (CLAUDE.md §6).
/// </summary>
public abstract class IncidentExecutorBase<TIn>(string id, IncidentStore store) : Executor<TIn>(id)
{
    protected IncidentStore Store { get; } = store;

    protected abstract IEnumerable<Type> SentMessageTypes { get; }

    protected override ProtocolBuilder ConfigureProtocol(ProtocolBuilder protocolBuilder)
    {
        ArgumentNullException.ThrowIfNull(protocolBuilder);
        return base.ConfigureProtocol(protocolBuilder)
            .SendsMessageTypes(SentMessageTypes)
            .YieldsOutput<IncidentOutcome>();
    }

    /// <summary>A span for this step, parented to the incident trace even after a restart.</summary>
    protected static Activity? StartStepActivity(string name, IncidentRecord incident, ActivityKind kind = ActivityKind.Internal)
    {
        var parent = Activity.Current?.Context ?? OrchestratorTelemetry.ParentFrom(incident.TraceParent);
        var activity = OrchestratorTelemetry.Source.StartActivity(name, kind, parent);
        activity?.SetTag("vigil.incident.id", incident.IncidentId);
        activity?.SetTag("vigil.incident.skill", IncidentStore.Wire(incident.Skill));
        return activity;
    }

    protected async Task<IncidentRecord> LoadAsync(string incidentId, CancellationToken ct) =>
        await Store.GetIncidentAsync(incidentId, ct) ?? throw new InvalidOperationException($"Unknown incident {incidentId}");

    /// <summary>True (and the outcome yielded) if the incident is already past this executor.</summary>
    protected static async Task<bool> AlreadyDoneAsync(IncidentRecord incident, IReadOnlySet<IncidentState> handledStates, IWorkflowContext context, CancellationToken ct)
    {
        if (handledStates.Contains(incident.State))
        {
            return false;
        }

        await context.YieldOutputAsync(new IncidentOutcome(incident.IncidentId, IncidentStore.Wire(incident.State), "already past this step"), ct);
        return true;
    }

    protected Task<bool> RecordOrchestratorStepAsync(string incidentId, string stepId, AgentStepKind kind, string summary, CancellationToken ct) =>
        Store.RecordStepAsync(new AgentStep
        {
            IncidentId = incidentId,
            StepId = stepId,
            Agent = AgentStepAgent.Orchestrator,
            Kind = kind,
            Summary = Truncate(summary, 4000),
            TraceId = OrchestratorTelemetry.CurrentTraceId(),
        }, ct);

    /// <summary>Budget exhausted, agent failure or no agent for the skill: stop with findings, never loop.</summary>
    protected async Task EscalateAsync(string incidentId, string reason, IWorkflowContext context, CancellationToken ct)
    {
        Activity.Current?.SetTag("vigil.incident.escalation_reason", reason);
        await RecordOrchestratorStepAsync(incidentId, "orch:escalated", AgentStepKind.Thought, "Escalated to a human: " + reason, ct);
        await Store.TransitionAsync(incidentId, IncidentStore.InFlight, IncidentState.Escalated, reason, ct, escalationReason: reason);
        await context.YieldOutputAsync(new IncidentOutcome(incidentId, nameof(IncidentState.Escalated), reason), ct);
    }

    protected static string Truncate(string s, int max) => s.Length <= max ? s : s[..(max - 1)] + "…";
}
