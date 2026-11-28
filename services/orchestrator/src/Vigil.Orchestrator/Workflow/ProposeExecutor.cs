using System.Globalization;
using System.Text.Json;
using Microsoft.Agents.AI.Workflows;
using Vigil.Contracts;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Persistence;

namespace Vigil.Orchestrator.Workflow;

/// <summary>
/// Investigating → Proposed: stores the validated <see cref="Diagnosis"/>. Phase 4 continues from
/// here with policy, the <c>RemediationProposal</c> event and human approval.
/// </summary>
public sealed class ProposeExecutor(IncidentStore store, ContractValidator contracts) : IncidentExecutorBase<InvestigationFinished>("propose", store)
{
    private static readonly IReadOnlySet<IncidentState> Handles = new HashSet<IncidentState> { IncidentState.Investigating };

    protected override IEnumerable<Type> SentMessageTypes => [];

    public override async ValueTask HandleAsync(InvestigationFinished message, IWorkflowContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);
        var incident = await LoadAsync(message.IncidentId, cancellationToken);
        if (await AlreadyDoneAsync(incident, Handles, context, cancellationToken))
        {
            return;
        }

        using var activity = StartStepActivity("incident.propose", incident);
        var diagnosis = contracts.Parse<Diagnosis>(message.DiagnosisJson);
        var category = IncidentStore.Wire(diagnosis.Category);
        var action = IncidentStore.Wire(diagnosis.ProposedAction.Action);
        activity?.SetTag("vigil.diagnosis.category", category);
        activity?.SetTag("vigil.diagnosis.confidence", diagnosis.Confidence);

        var summary = string.Create(CultureInfo.InvariantCulture,
            $"Diagnosis from {message.Agent}: {category} (confidence {diagnosis.Confidence:0.00}). {diagnosis.RootCause} Proposed action: {action} {string.Join(", ", diagnosis.ProposedAction.Params.Select(kv => $"{kv.Key}={kv.Value}"))}. Evidence items: {diagnosis.Evidence.Count}.");
        await RecordOrchestratorStepAsync(incident.IncidentId, "orch:proposal", AgentStepKind.Proposal, Truncate(summary, 4000), cancellationToken);
        await Store.TransitionAsync(incident.IncidentId, Handles, IncidentState.Proposed, $"{category} ({diagnosis.Confidence.ToString("0.00", CultureInfo.InvariantCulture)})",
            cancellationToken, diagnosisJson: message.DiagnosisJson);
        await context.YieldOutputAsync(new IncidentOutcome(incident.IncidentId, nameof(IncidentState.Proposed), category), cancellationToken);
    }
}
