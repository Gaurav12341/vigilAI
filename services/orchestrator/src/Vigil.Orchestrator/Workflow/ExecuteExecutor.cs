using Microsoft.Agents.AI.Workflows;
using Vigil.Contracts;
using Vigil.Orchestrator.Executor;
using Vigil.Orchestrator.Persistence;

namespace Vigil.Orchestrator.Workflow;

/// <summary>
/// AwaitingApproval → Rejected, or → Executing → Verifying → Resolved | Failed. Receives the
/// approval port's response and hands an approved proposal to the deterministic
/// <see cref="RemediationExecutor"/>. This executor makes no decisions of its own.
/// </summary>
public sealed class ExecuteExecutor(IncidentStore store, RemediationStore remediation, RemediationExecutor executor)
    : IncidentExecutorBase<ApprovalResolved>("execute", store)
{
    private static readonly IReadOnlySet<IncidentState> Handles = new HashSet<IncidentState>
    {
        IncidentState.AwaitingApproval, IncidentState.Executing, IncidentState.Verifying,
    };

    private static readonly IReadOnlySet<IncidentState> FromAwaiting = new HashSet<IncidentState> { IncidentState.AwaitingApproval };

    protected override IEnumerable<Type> SentMessageTypes => [];

    public override async ValueTask HandleAsync(ApprovalResolved message, IWorkflowContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);
        var ct = cancellationToken;
        var incident = await LoadAsync(message.IncidentId, ct);
        if (await AlreadyDoneAsync(incident, Handles, context, ct))
        {
            return;
        }

        using var activity = StartStepActivity("incident.execute", incident);
        activity?.SetTag("vigil.proposal.id", message.ProposalId);
        activity?.SetTag("vigil.decision.approved", message.Approved);
        activity?.SetTag("vigil.decision.by", message.By);

        if (!message.Approved)
        {
            await Store.TransitionAsync(incident.IncidentId, FromAwaiting, IncidentState.Rejected, $"rejected by {message.By}: {message.Reason}", ct);
            await context.YieldOutputAsync(new IncidentOutcome(incident.IncidentId, nameof(IncidentState.Rejected), message.By), ct);
            return;
        }

        var record = await remediation.GetProposalForIncidentAsync(incident.IncidentId, ct)
            ?? throw new InvalidOperationException($"incident {incident.IncidentId} has no proposal");
        await Store.TransitionAsync(incident.IncidentId, FromAwaiting, IncidentState.Executing, $"approved by {message.By}", ct);
        var final = await executor.ExecuteAsync(remediation.ParseProposal(record), ct);
        await context.YieldOutputAsync(new IncidentOutcome(incident.IncidentId, IncidentStore.Wire(final), message.By), ct);
    }
}
