using System.Globalization;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Extensions.Options;
using Vigil.Contracts;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Remediation;

namespace Vigil.Orchestrator.Workflow;

/// <summary>
/// Investigating → Proposed → AwaitingApproval. Stores the validated <see cref="Diagnosis"/>, builds
/// the <see cref="RemediationProposal"/> from it (deterministic catalog), publishes it, applies the
/// approval policy and then asks the approval port for a decision. A proposal the executor would
/// refuse (not allow-listed, out of bounds, wrong namespace) is escalated instead.
/// Every step is idempotent, so a replay after a crash publishes nothing twice.
/// </summary>
public sealed class ProposeExecutor(
    IncidentStore store,
    RemediationStore remediation,
    ApprovalPolicy policy,
    ContractValidator contracts,
    TimeProvider clock,
    IOptions<OrchestratorOptions> options) : IncidentExecutorBase<InvestigationFinished>("propose", store)
{
    private static readonly IReadOnlySet<IncidentState> Handles = new HashSet<IncidentState>
    {
        IncidentState.Investigating, IncidentState.Proposed, IncidentState.AwaitingApproval,
    };

    private static readonly IReadOnlySet<IncidentState> FromInvestigating = new HashSet<IncidentState> { IncidentState.Investigating };
    private static readonly IReadOnlySet<IncidentState> FromProposed = new HashSet<IncidentState> { IncidentState.Proposed };

    protected override IEnumerable<Type> SentMessageTypes => [typeof(ApprovalRequested)];

    public override async ValueTask HandleAsync(InvestigationFinished message, IWorkflowContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);
        var ct = cancellationToken;
        var incident = await LoadAsync(message.IncidentId, ct);
        if (await AlreadyDoneAsync(incident, Handles, context, ct))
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
        await RecordOrchestratorStepAsync(incident.IncidentId, "orch:diagnosis", AgentStepKind.Thought, summary, ct);
        await Store.TransitionAsync(incident.IncidentId, FromInvestigating, IncidentState.Proposed,
            $"{category} ({diagnosis.Confidence.ToString("0.00", CultureInfo.InvariantCulture)})", ct, diagnosisJson: message.DiagnosisJson);

        var proposal = ProposalBuilder.Build(incident.IncidentId, diagnosis, options.Value.Environment, out _, out var invalid);
        if (proposal is null)
        {
            await EscalateAsync(incident.IncidentId, "the proposed action was refused by the executor allow-list: " + invalid, context, ct);
            return;
        }

        activity?.SetTag("vigil.proposal.id", proposal.ProposalId);
        activity?.SetTag("vigil.proposal.risk", ProposalBuilder.Wire(proposal.Risk));
        await remediation.CreateProposalAsync(proposal, ct);
        await RecordOrchestratorStepAsync(incident.IncidentId, "orch:proposal", AgentStepKind.Proposal, string.Create(CultureInfo.InvariantCulture,
            $"Proposal {proposal.ProposalId}: {action} {string.Join(", ", proposal.Params.Select(kv => $"{kv.Key}={kv.Value}"))} (risk {ProposalBuilder.Wire(proposal.Risk)}). Blast radius: {proposal.BlastRadius}. Verify: {proposal.Verification.Description}. Rollback: {proposal.RollbackPlan}"), ct);

        var autoReason = policy.AutoApproveReason(proposal);
        if (autoReason is not null)
        {
            activity?.SetTag("vigil.policy.auto_approved", true);
            await remediation.RecordPolicyDecisionAsync(incident.IncidentId, new ApprovalDecision
            {
                ProposalId = proposal.ProposalId,
                Decision = ApprovalDecisionDecision.Approved,
                By = ApprovalPolicy.PolicyActor,
                Reason = autoReason,
                At = clock.GetUtcNow(),
            }, ct);
        }

        await Store.TransitionAsync(incident.IncidentId, FromProposed, IncidentState.AwaitingApproval,
            autoReason is null ? "waiting for a human decision" : "auto-approved by policy", ct);
        await context.SendMessageAsync(new ApprovalRequested(incident.IncidentId, proposal.ProposalId), cancellationToken: ct);
    }
}
