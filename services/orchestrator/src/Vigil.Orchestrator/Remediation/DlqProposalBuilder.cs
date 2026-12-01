using System.Globalization;
using Vigil.Contracts;
using Vigil.Orchestrator.Dlq;

namespace Vigil.Orchestrator.Remediation;

/// <summary>
/// Turns dlq-agent's validated <see cref="DlqFix"/>es into one <c>replay_dlq</c> proposal over the
/// incident's claimed offset ranges. Topic, ranges and target come from the orchestrator (watcher
/// claim and allow-list), never from the agent; risk, rollback plan and verification from
/// <see cref="ActionCatalog"/>. Returns null (with the reason) when no fix is actionable, i.e.
/// every cluster needs a human.
/// </summary>
public static class DlqProposalBuilder
{
    private const int MaxEvidence = 20;

    public static RemediationProposal? Build(string incidentId, string topic, string target, IReadOnlyList<OffsetRange> ranges, IReadOnlyList<DlqFix> fixes, out string? error)
    {
        ArgumentNullException.ThrowIfNull(fixes);
        var replayable = fixes.Where(f => f.FixType is DlqFixFixType.JsonTransform or DlqFixFixType.RetryWithBackoff).ToList();
        var quarantined = fixes.Where(f => f.FixType == DlqFixFixType.Quarantine).ToList();
        if (replayable.Count == 0 && quarantined.Count == 0)
        {
            error = "every failure cluster needs a human (" + string.Join("; ", fixes.Select(f => $"{f.FixId}: {Wire(f.Classification)} → {Wire(f.FixType)}")) + ")";
            return null;
        }

        var total = ranges.Sum(r => r.Count);
        var p = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["namespace"] = ActionCatalog.AllowedNamespace,
            ["topic"] = topic,
            ["maxMessages"] = Math.Max(1, total).ToString(CultureInfo.InvariantCulture),
            ["ranges"] = string.Join(",", ranges),
        };
        var action = ActionCatalog.Validate(ActionType.ReplayDlq, p, out error);
        if (action is null)
        {
            return null;
        }

        var parts = new List<string>();
        if (replayable.Count > 0)
        {
            parts.Add($"replays fixed messages of {string.Join(", ", replayable.Select(f => $"{f.FixId} ({Wire(f.Classification)}, {Wire(f.FixType)})"))} to {target}");
        }

        if (quarantined.Count > 0)
        {
            parts.Add($"quarantines {string.Join(", ", quarantined.Select(f => f.FixId))}");
        }

        var others = fixes.Count - replayable.Count - quarantined.Count;
        if (others > 0)
        {
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"leaves {others} cluster(s) in the DLQ for a human"));
        }

        return new RemediationProposal
        {
            ProposalId = ProposalBuilder.ProposalId(incidentId),
            IncidentId = incidentId,
            Action = ActionType.ReplayDlq,
            Params = p,
            Evidence = [.. fixes.Take(MaxEvidence).Select(f => new Evidence
            {
                Tool = "kafka.peek_dlq",
                Query = $"topic={topic}; signature={f.ErrorSignature}",
                Finding = string.Create(CultureInfo.InvariantCulture,
                    $"{f.FixId}: {f.MessageCount} sampled message(s), {Wire(f.Classification)} → {Wire(f.FixType)}") +
                    (f.Transform.Count > 0 ? $" ({string.Join(", ", f.Transform.Select(Op))})" : string.Empty) +
                    (f.FixType is DlqFixFixType.JsonTransform or DlqFixFixType.RetryWithBackoff
                        ? string.Create(CultureInfo.InvariantCulture, $"; validated on the sample against the consumer schema: {f.Validation.Passed}/{f.Validation.SampleSize} pass")
                        : string.Empty),
            })],
            Risk = action.Spec.Risk,
            BlastRadius = string.Create(CultureInfo.InvariantCulture,
                $"{total} dead-lettered message(s) of {topic} ({p["ranges"]}): {string.Join("; ", parts)}. Consumers of {target} receive the replayed copies (fulfillment is idempotent)."),
            RollbackPlan = action.Spec.RollbackPlan,
            Verification = ActionCatalog.ReplayVerification(incidentId),
        };
    }

    private static string Op(TransformOp o) => o.Op switch
    {
        TransformOpOp.Rename => $"rename {o.Path}→{o.To}",
        TransformOpOp.Cast => $"cast {o.Path}→{o.To}",
        TransformOpOp.Set => $"set {o.Path}",
        _ => $"remove {o.Path}",
    };

    private static string Wire<T>(T value)
        where T : struct, Enum => Persistence.IncidentStore.Wire(value);
}
