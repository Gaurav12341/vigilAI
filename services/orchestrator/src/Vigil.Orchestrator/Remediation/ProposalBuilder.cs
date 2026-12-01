using System.Globalization;
using Vigil.Contracts;
using Vigil.Orchestrator.Persistence;

namespace Vigil.Orchestrator.Remediation;

/// <summary>
/// Turns a schema-valid <see cref="Diagnosis"/> into a <see cref="RemediationProposal"/>.
/// The agent contributes the action, its parameters and the evidence; risk, blast radius, rollback
/// plan and the verification check come from <see cref="ActionCatalog"/>, never from the LLM.
/// </summary>
public static class ProposalBuilder
{
    private const int MaxEvidence = 20;

    public static string ProposalId(string incidentId) => incidentId + ":p1";

    /// <summary>Returns null and an error if the diagnosis proposes an action the executor would refuse.</summary>
    public static RemediationProposal? Build(string incidentId, Diagnosis diagnosis, string environment, out ValidatedAction? action, out string? error)
    {
        ArgumentNullException.ThrowIfNull(diagnosis);
        if (diagnosis.ProposedAction.Action == ActionType.ReplayDlq)
        {
            action = null;
            error = "replay_dlq is proposed by the DLQ skill from validated fixes, not from an RCA diagnosis";
            return null;
        }

        action = ActionCatalog.Validate(diagnosis.ProposedAction.Action, diagnosis.ProposedAction.Params, out error);
        if (action is null)
        {
            return null;
        }

        return new RemediationProposal
        {
            ProposalId = ProposalId(incidentId),
            IncidentId = incidentId,
            Action = action.Action,
            Params = new Dictionary<string, string>(action.Params, StringComparer.Ordinal),
            Evidence = [.. diagnosis.Evidence.Take(MaxEvidence)],
            Risk = action.Spec.Risk,
            BlastRadius = BlastRadius(action, environment),
            RollbackPlan = action.Spec.RollbackPlan,
            Verification = ActionCatalog.VerificationFor(diagnosis.Category),
        };
    }

    private static string BlastRadius(ValidatedAction a, string environment)
    {
        var target = $"deployment {a.Namespace}/{a.Deployment}";
        var where = string.Equals(environment, "lite", StringComparison.Ordinal) ? " (lite profile: one container, brief downtime while it restarts)" : string.Empty;
        return a.Action switch
        {
            ActionType.RestartDeployment => $"{target}: all pods restart{where}",
            ActionType.ScaleDeployment => $"{target}: replica count changes to {a.Params["replicas"]}",
            ActionType.PatchResources => string.Create(CultureInfo.InvariantCulture,
                $"{target}, container {a.Params["container"]}: limits change ({Limits(a.Params)}); pods may restart{where}"),
            ActionType.RollbackDeployment => $"{target}: previous revision rolls out",
            ActionType.ApplyConfig => $"{target}: {a.Params["key"]}={a.Params["value"]}, pods restart to pick it up",
            ActionType.PauseConsumer => $"{target}: consumer group {a.Params["consumerGroup"]} stops consuming (lag grows until resumed)",
            _ => target,
        };
    }

    private static readonly string[] LimitKeys = ["memoryLimit", "cpuLimit"];

    private static string Limits(IReadOnlyDictionary<string, string> p) =>
        string.Join(", ", LimitKeys.Where(p.ContainsKey).Select(k => $"{k}={p[k]}"));

    public static string Wire(Risk r) => IncidentStore.Wire(r);
}
