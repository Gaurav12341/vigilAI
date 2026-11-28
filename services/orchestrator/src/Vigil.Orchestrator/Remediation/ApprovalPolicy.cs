using Microsoft.Extensions.Options;
using Vigil.Contracts;

namespace Vigil.Orchestrator.Remediation;

/// <summary>
/// Who approves a proposal (CLAUDE.md §7.2). Default: a human approves everything.
/// With <c>AUTO_APPROVE=true</c>, low-risk actions in the <c>shopflow</c> namespace are approved by
/// policy; the decision is recorded and published like a human one, by <see cref="PolicyActor"/>.
/// </summary>
public sealed class ApprovalPolicy(IOptions<OrchestratorOptions> options)
{
    public const string PolicyActor = "policy:auto-approve";

    /// <summary>Returns the reason for auto-approval, or null if a human must decide.</summary>
    public string? AutoApproveReason(RemediationProposal proposal)
    {
        ArgumentNullException.ThrowIfNull(proposal);
        if (!options.Value.AutoApprove)
        {
            return null;
        }

        var inScope = proposal.Params.TryGetValue("namespace", out var ns) && string.Equals(ns, ActionCatalog.AllowedNamespace, StringComparison.Ordinal);
        return proposal.Risk == Risk.Low && inScope
            ? $"AUTO_APPROVE=true: {ActionCatalog.Wire(proposal.Action)} is low risk in namespace {ActionCatalog.AllowedNamespace}"
            : null;
    }
}
