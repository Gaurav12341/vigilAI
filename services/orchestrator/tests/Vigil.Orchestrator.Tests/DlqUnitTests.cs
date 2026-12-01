using Vigil.Contracts;
using Vigil.Orchestrator.Dlq;
using Vigil.Orchestrator.Executor;
using Vigil.Orchestrator.Remediation;

namespace Vigil.Orchestrator.Tests;

public sealed class DlqUnitTests
{
    private static Dictionary<string, string> Replay(string ranges = "0:0-40", string max = "40", string ns = "shopflow", string topic = "shopflow.orders.dlq") =>
        new(StringComparer.Ordinal) { ["namespace"] = ns, ["topic"] = topic, ["maxMessages"] = max, ["ranges"] = ranges };

    [Fact]
    public void ReplayDlqIsAllowListedWithBounds()
    {
        var ok = ActionCatalog.Validate(ActionType.ReplayDlq, Replay(), out var error);
        Assert.Null(error);
        Assert.Equal("shopflow.orders.dlq", ok!.Deployment);
        Assert.False(ok.Spec.Reversible);
        Assert.Equal(Risk.Medium, ok.Spec.Risk);
    }

    [Theory]
    [InlineData("0:0-40", "39", "shopflow", "shopflow.orders.dlq", "more than maxMessages")]
    [InlineData("0:40-0", "40", "shopflow", "shopflow.orders.dlq", "ranges")]
    [InlineData("0:0-10,0:10-20", "40", "shopflow", "shopflow.orders.dlq", "ranges")]
    [InlineData("0:0-40", "20000", "shopflow", "shopflow.orders.dlq", "maxMessages")]
    [InlineData("0:0-40", "40", "kube-system", "shopflow.orders.dlq", "outside the executor's scope")]
    [InlineData("0:0-40", "40", "shopflow", "orders; rm -rf", "invalid topic")]
    public void ReplayDlqOutOfBoundsIsRefused(string ranges, string max, string ns, string topic, string expected)
    {
        Assert.Null(ActionCatalog.Validate(ActionType.ReplayDlq, Replay(ranges, max, ns, topic), out var error));
        Assert.Contains(expected, error, StringComparison.Ordinal);
    }

    [Fact]
    public void ParsesRanges() =>
        Assert.Equal([new OffsetRange(0, 5, 9), new OffsetRange(2, 0, 1)], ActionCatalog.ParseRanges("0:5-9, 2:0-1"));

    [Fact]
    public void AnRcaDiagnosisCannotProposeAReplay()
    {
        var diagnosis = new Diagnosis
        {
            RootCause = "x",
            Category = RcaCategory.ConsumerLagPoisonMessage,
            Confidence = 0.9,
            ProposedAction = new ProposedAction { Action = ActionType.ReplayDlq, Params = Replay() },
        };

        Assert.Null(ProposalBuilder.Build("inc-1", diagnosis, "lite", out _, out var error));
        Assert.Contains("DLQ skill", error, StringComparison.Ordinal);
    }

    private static DlqFix Fix(string id, DlqClassification c, DlqFixFixType t) => new()
    {
        FixId = id,
        Topic = "shopflow.orders.dlq",
        Classification = c,
        ErrorSignature = "sig " + id,
        MessageCount = 10,
        FixType = t,
        Transform = t == DlqFixFixType.JsonTransform ? [new TransformOp { Op = TransformOpOp.Rename, Path = "/a_b", To = "/aB" }] : [],
        Validation = new DlqFixValidation { SampleSize = 10, Passed = t == DlqFixFixType.JsonTransform ? 10 : 0, Failed = 0 },
    };

    [Fact]
    public void BuildsOneReplayProposalOverTheClaimedRanges()
    {
        var p = DlqProposalBuilder.Build("inc-1", "shopflow.orders.dlq", "shopflow.orders.v1", [new OffsetRange(0, 100, 147)],
            [Fix("fix-1", DlqClassification.SchemaDrift, DlqFixFixType.JsonTransform), Fix("fix-2", DlqClassification.InvalidPayload, DlqFixFixType.Quarantine),
             Fix("fix-3", DlqClassification.CodeBug, DlqFixFixType.Escalate)], out var error);

        Assert.Null(error);
        Assert.Equal(ActionType.ReplayDlq, p!.Action);
        Assert.Equal(("0:100-147", "47"), (p.Params["ranges"], p.Params["maxMessages"]));
        Assert.Equal(3, p.Evidence.Count);
        Assert.Contains("10/10 pass", p.Evidence[0].Finding, StringComparison.Ordinal);
        Assert.Contains("quarantines fix-2", p.BlastRadius, StringComparison.Ordinal);
        Assert.Contains("1 cluster(s) in the DLQ for a human", p.BlastRadius, StringComparison.Ordinal);
        Assert.Contains("replay_incident=\"inc-1\"", p.Verification.Promql, StringComparison.Ordinal);
    }

    [Fact]
    public void NothingActionableGivesNoProposal()
    {
        Assert.Null(DlqProposalBuilder.Build("inc-1", "shopflow.orders.dlq", "shopflow.orders.v1", [new OffsetRange(0, 0, 5)],
            [Fix("fix-1", DlqClassification.SchemaDrift, DlqFixFixType.SchemaEvolution)], out var error));
        Assert.Contains("needs a human", error, StringComparison.Ordinal);
    }

    [Fact]
    public void LedgerCountsText()
    {
        var text = RemediationExecutor.CountsText(new Dictionary<(string, string), int>
        {
            [("replay", "produced")] = 30,
            [("quarantine", "quarantined")] = 5,
            [("unmatched", "left")] = 2,
        });
        Assert.Equal("replayed 30, quarantined 5, left for a human 0, unmatched 2, fix failed 0", text);
    }
}
