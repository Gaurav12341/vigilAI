using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Vigil.Contracts;
using Vigil.Orchestrator.Messaging;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Workflow;

namespace Vigil.Orchestrator.Tests;

/// <summary>
/// Phase 4 on the real host: proposal → approval (Kafka decision, like the console) → deterministic
/// executor → verification → Resolved, rollback on failed verification, rejection, AUTO_APPROVE,
/// allow-list refusals, and approval/executor durability across "kills".
/// </summary>
[Collection(nameof(OrchestratorIntegration))]
public sealed class RemediationTests(OrchestratorFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IncidentStore Store => fixture.Services.GetRequiredService<IncidentStore>();

    private RemediationStore Remediation => fixture.Services.GetRequiredService<RemediationStore>();

    private IncidentRunner Runner => fixture.Services.GetRequiredService<IncidentRunner>();

    [Fact]
    public async Task ApprovalFromKafkaIsExecutedVerifiedAndResolved()
    {
        var (id, deployment) = await NewIncidentAsync(Patch("512Mi"));
        Assert.Null(await Runner.RunOnceAsync(id, Ct));
        Assert.Equal(IncidentState.AwaitingApproval, (await Store.GetIncidentAsync(id, Ct))!.State);
        Assert.False(fixture.Cluster.Applies.ContainsKey(deployment)); // nothing happens before approval

        var proposal = (await Remediation.GetProposalForIncidentAsync(id, Ct))!;
        await PublishDecisionAsync(proposal.ProposalId, "approved", "alice", "looks right");

        var done = await WaitForStateAsync(id, IncidentState.Resolved);
        Assert.Equal(1, fixture.Cluster.Applies[deployment]);
        Assert.Equal(512L << 20, fixture.Cluster.Current(deployment).MemoryBytes);
        var states = (await Store.ListTransitionsAsync(id, Ct)).Select(t => t.ToState);
        Assert.Equal(["Detected", "Triaging", "Investigating", "Proposed", "AwaitingApproval", "Executing", "Verifying", "Resolved"], states);

        var result = JsonDocument.Parse((await Remediation.GetActionRunAsync(proposal.ProposalId, Ct))!.ResultJson!).RootElement;
        Assert.Equal("succeeded", result.GetProperty("status").GetString());
        Assert.True(result.GetProperty("verification").GetProperty("passed").GetBoolean());
        Assert.False(result.GetProperty("rolledBack").GetBoolean());
        Assert.Equal(1, await OutboxCountAsync(id, Topics.ActionResultType));
        Assert.Equal(1, await OutboxCountAsync(id, Topics.ProposalType));
        Assert.Contains(fixture.Metrics.Queries, q => q.Contains("dotnet_process_memory_working_set_bytes", StringComparison.Ordinal) && q.Contains("[1s]", StringComparison.Ordinal));

        var audit = await AuditEventsAsync(id);
        Assert.Contains(("alice", "decision.approved"), audit);
        Assert.Contains(("orchestrator", "executor.applied"), audit);
        Assert.Contains(("orchestrator", "executor.result"), audit);
        Assert.Equal(IncidentState.Resolved, done.State);
    }

    [Fact]
    public async Task FailedVerificationRollsBackAndFails()
    {
        var (id, deployment) = await NewIncidentAsync(Patch("448Mi"));
        Assert.Null(await Runner.RunOnceAsync(id, Ct));
        var proposal = (await Remediation.GetProposalForIncidentAsync(id, Ct))!;
        await DecideAsync(proposal.ProposalId, "approved", "bob");

        fixture.Metrics.Value = 400d * 1024 * 1024; // memory still above the 250 MiB threshold
        try
        {
            Assert.Null(await Runner.RunOnceAsync(id, Ct));
        }
        finally
        {
            fixture.Metrics.Value = 0;
        }

        var incident = await Store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.Failed, incident!.State);
        Assert.Equal(1, fixture.Cluster.Applies[deployment]);
        Assert.Equal(1, fixture.Cluster.Rollbacks[deployment]);
        Assert.Equal(384L << 20, fixture.Cluster.Current(deployment).MemoryBytes); // back to the snapshot

        var result = JsonDocument.Parse((await Remediation.GetActionRunAsync(proposal.ProposalId, Ct))!.ResultJson!).RootElement;
        Assert.Equal("failed", result.GetProperty("status").GetString());
        Assert.True(result.GetProperty("rolledBack").GetBoolean());
        Assert.False(result.GetProperty("verification").GetProperty("passed").GetBoolean());
        Assert.Equal(400d * 1024 * 1024, result.GetProperty("verification").GetProperty("observed").GetDouble());
        Assert.Equal("rolled_back", (await Remediation.GetActionRunAsync(proposal.ProposalId, Ct))!.Phase);
    }

    [Fact]
    public async Task PendingApprovalSurvivesARestartAndResumesFromTheCheckpoint()
    {
        var (id, deployment) = await NewIncidentAsync(Patch("512Mi"));
        Assert.Null(await Runner.RunOnceAsync(id, Ct)); // halts on the approval port

        // "Restart": a brand-new runner (no in-memory state) resumes from the checkpoint and,
        // with no decision yet, halts on the same pending request without redoing any step.
        var stepsBefore = (await Store.ListStepsAsync(id, Ct)).Count;
        Assert.Null(await NewRunner().RunOnceAsync(id, Ct));
        Assert.Equal(IncidentState.AwaitingApproval, (await Store.GetIncidentAsync(id, Ct))!.State);
        Assert.Equal(stepsBefore, (await Store.ListStepsAsync(id, Ct)).Count);

        // The decision is recorded while "no orchestrator is running"; the next process picks it up.
        var proposal = (await Remediation.GetProposalForIncidentAsync(id, Ct))!;
        await DecideAsync(proposal.ProposalId, "approved", "carol");
        Assert.Null(await NewRunner().RunOnceAsync(id, Ct));

        Assert.Equal(IncidentState.Resolved, (await Store.GetIncidentAsync(id, Ct))!.State);
        Assert.Equal(1, fixture.Cluster.Applies[deployment]);
        Assert.Equal(1, await OutboxCountAsync(id, Topics.ProposalType));
        var states = (await Store.ListTransitionsAsync(id, Ct)).Select(t => t.ToState).ToList();
        Assert.Equal(states.Count, states.Distinct().Count()); // no repeated transitions
    }

    [Fact]
    public async Task KillWhileApplyingResumesWithoutApplyingTwice()
    {
        var (id, deployment) = await NewIncidentAsync(Patch("512Mi"));
        Assert.Null(await Runner.RunOnceAsync(id, Ct));
        var proposal = (await Remediation.GetProposalForIncidentAsync(id, Ct))!;
        await DecideAsync(proposal.ProposalId, "approved", "dave");

        var hold = new TaskCompletionSource();
        fixture.Cluster.HoldApply[deployment] = hold;
        using (var kill = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var run = Runner.RunOnceAsync(id, kill.Token);
            var deadline = DateTime.UtcNow.AddSeconds(60);
            while (!fixture.Cluster.Applies.ContainsKey(deployment))
            {
                Assert.True(DateTime.UtcNow < deadline, "the executor never applied the approved action");
                Assert.False(run.IsCompleted, "the run ended before applying");
                await Task.Delay(20, Ct);
            }

            await kill.CancelAsync(); // dies after the change landed, before "applied" was recorded
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
        }

        fixture.Cluster.HoldApply.TryRemove(deployment, out _);
        Assert.Equal("applying", (await Remediation.GetActionRunAsync(proposal.ProposalId, Ct))!.Phase);

        Assert.Null(await NewRunner().RunOnceAsync(id, Ct));

        Assert.Equal(IncidentState.Resolved, (await Store.GetIncidentAsync(id, Ct))!.State);
        Assert.Equal(1, fixture.Cluster.Applies[deployment]); // detected as applied, not re-applied
        Assert.Equal(1, await OutboxCountAsync(id, Topics.ActionResultType));
    }

    [Fact]
    public async Task RejectionClosesTheIncidentWithoutTouchingTheCluster()
    {
        var (id, deployment) = await NewIncidentAsync(Patch("512Mi"));
        Assert.Null(await Runner.RunOnceAsync(id, Ct));
        var proposal = (await Remediation.GetProposalForIncidentAsync(id, Ct))!;
        await PublishDecisionAsync(proposal.ProposalId, "rejected", "erin", "not during the sale");

        var incident = await WaitForStateAsync(id, IncidentState.Rejected);
        Assert.False(fixture.Cluster.Applies.ContainsKey(deployment));
        Assert.Null(await Remediation.GetActionRunAsync(proposal.ProposalId, Ct));
        Assert.Contains(("erin", "decision.rejected"), await AuditEventsAsync(id));
        Assert.Equal(IncidentState.Rejected, incident.State);
    }

    [Fact]
    public async Task FirstDecisionWinsAndDuplicateEventsAreIgnored()
    {
        var (id, _) = await NewIncidentAsync(Patch("512Mi"));
        Assert.Null(await Runner.RunOnceAsync(id, Ct));
        var proposalId = (await Remediation.GetProposalForIncidentAsync(id, Ct))!.ProposalId;

        var first = await Remediation.RecordDecisionAsync("decisions", "ce-dup-" + id, Decision(proposalId, "rejected", "frank"), Ct);
        var replay = await Remediation.RecordDecisionAsync("decisions", "ce-dup-" + id, Decision(proposalId, "rejected", "frank"), Ct);
        var conflicting = await Remediation.RecordDecisionAsync("decisions", "ce-other-" + id, Decision(proposalId, "approved", "grace"), Ct);
        var unknown = await Remediation.RecordDecisionAsync("decisions", "ce-unknown-" + id, Decision("inc-nope:p1", "approved", "grace"), Ct);

        Assert.Equal(DecisionOutcome.Recorded, first.Outcome);
        Assert.Equal(DecisionOutcome.DuplicateEvent, replay.Outcome);
        Assert.Equal(DecisionOutcome.AlreadyDecided, conflicting.Outcome);
        Assert.Equal(DecisionOutcome.UnknownProposal, unknown.Outcome);
        Assert.Equal(ApprovalDecisionDecision.Rejected, (await Remediation.GetDecisionAsync(proposalId, Ct))!.Decision);
        Assert.Contains(("grace", "decision.ignored_already_decided"), await AuditEventsAsync(id));
    }

    [Fact]
    public async Task AutoApproveRunsLowRiskActionsOnlyAndRecordsThePolicyDecision()
    {
        var (restartId, restartDeployment) = await NewIncidentAsync(Restart());
        var (patchId, _) = await NewIncidentAsync(Patch("512Mi"));
        fixture.PolicyOptions.AutoApprove = true;
        try
        {
            Assert.Null(await Runner.RunOnceAsync(restartId, Ct));
            Assert.Null(await Runner.RunOnceAsync(patchId, Ct));
        }
        finally
        {
            fixture.PolicyOptions.AutoApprove = false;
        }

        Assert.Equal(IncidentState.Resolved, (await Store.GetIncidentAsync(restartId, Ct))!.State);
        Assert.Equal(1, fixture.Cluster.Applies[restartDeployment]);
        var decision = await Remediation.GetDecisionAsync((await Remediation.GetProposalForIncidentAsync(restartId, Ct))!.ProposalId, Ct);
        Assert.Equal("policy:auto-approve", decision!.By);
        Assert.Equal(1, await OutboxCountAsync(restartId, Topics.DecisionType)); // published like a human decision

        Assert.Equal(IncidentState.AwaitingApproval, (await Store.GetIncidentAsync(patchId, Ct))!.State); // medium risk: human
        Assert.Null(await Remediation.GetDecisionAsync((await Remediation.GetProposalForIncidentAsync(patchId, Ct))!.ProposalId, Ct));
    }

    [Fact]
    public async Task ProposalOutsideTheAllowListIsEscalatedAndNeverExecuted()
    {
        var (otherNs, _) = await NewIncidentAsync(d => FakeAgent.DiagnosisWith("restart_deployment", $$"""{"namespace":"kube-system","deployment":"{{d}}"}"""));
        var (tooBig, _) = await NewIncidentAsync(d => FakeAgent.DiagnosisWith("scale_deployment", $$"""{"namespace":"shopflow","deployment":"{{d}}","replicas":"50"}"""));

        Assert.Null(await Runner.RunOnceAsync(otherNs, Ct));
        Assert.Null(await Runner.RunOnceAsync(tooBig, Ct));

        var a = await Store.GetIncidentAsync(otherNs, Ct);
        Assert.Equal(IncidentState.Escalated, a!.State);
        Assert.Contains("outside the executor's scope", a.EscalationReason, StringComparison.Ordinal);
        Assert.Null(await Remediation.GetProposalForIncidentAsync(otherNs, Ct));
        var b = await Store.GetIncidentAsync(tooBig, Ct);
        Assert.Equal(IncidentState.Escalated, b!.State);
        Assert.Contains("replicas must be", b.EscalationReason, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ApprovedActionTheAdapterCannotRunFailsItsDryRun()
    {
        var (id, deployment) = await NewIncidentAsync(d => FakeAgent.DiagnosisWith("scale_deployment", $$"""{"namespace":"shopflow","deployment":"{{d}}","replicas":"2"}"""));
        Assert.Null(await Runner.RunOnceAsync(id, Ct));
        await DecideAsync((await Remediation.GetProposalForIncidentAsync(id, Ct))!.ProposalId, "approved", "heidi");
        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        Assert.Equal(IncidentState.Failed, (await Store.GetIncidentAsync(id, Ct))!.State);
        Assert.False(fixture.Cluster.Applies.ContainsKey(deployment));
        var result = JsonDocument.Parse((await Remediation.GetActionRunAsync((await Remediation.GetProposalForIncidentAsync(id, Ct))!.ProposalId, Ct))!.ResultJson!).RootElement;
        Assert.Equal("dry_run_failed", result.GetProperty("status").GetString());
    }

    // ------------------------------------------------------------------ helpers

    private static Func<string, string> Patch(string memoryLimit) =>
        d => FakeAgent.DiagnosisWith("patch_resources", $$"""{"namespace":"shopflow","deployment":"{{d}}","container":"{{d}}","memoryLimit":"{{memoryLimit}}"}""");

    private static Func<string, string> Restart() =>
        d => FakeAgent.DiagnosisWith("restart_deployment", $$"""{"namespace":"shopflow","deployment":"{{d}}"}""");

    /// <summary>Opens an incident whose agent proposes an action on a deployment unique to this test.</summary>
    private async Task<(string IncidentId, string Deployment)> NewIncidentAsync(Func<string, string> diagnosis)
    {
        var unique = Guid.NewGuid().ToString("N");
        var deployment = "app-" + unique[..12];
        var signal = new Signal
        {
            SignalId = "sig-" + unique[..20],
            Source = SignalSource.Alertmanager,
            Kind = "ShopflowMemoryHigh",
            Labels = new Dictionary<string, string> { ["alertname"] = "ShopflowMemoryHigh", ["service"] = "shopflow", ["test"] = unique },
            FirstSeen = DateTimeOffset.UtcNow,
            Fingerprint = unique[..16],
        };
        var opened = await Store.OpenIncidentAsync("test", "ce-" + unique, signal, Skill.Rca, TimeSpan.FromMinutes(5), null, Ct);
        fixture.Agent.Script(opened.IncidentId!, new AgentScript(Steps: 2, DiagnosisJson: diagnosis(deployment)));
        return (opened.IncidentId!, deployment);
    }

    private IncidentRunner NewRunner() => ActivatorUtilities.CreateInstance<IncidentRunner>(fixture.Services);

    private static ApprovalDecision Decision(string proposalId, string decision, string by) => new()
    {
        ProposalId = proposalId,
        Decision = decision == "approved" ? ApprovalDecisionDecision.Approved : ApprovalDecisionDecision.Rejected,
        By = by,
        Reason = "test",
        At = DateTimeOffset.UtcNow,
    };

    private Task<RecordDecisionResult> DecideAsync(string proposalId, string decision, string by) =>
        Remediation.RecordDecisionAsync("test", "ce-" + Guid.NewGuid().ToString("N"), Decision(proposalId, decision, by), Ct);

    /// <summary>Publishes an ApprovalDecision CloudEvent the way the console does.</summary>
    private async Task PublishDecisionAsync(string proposalId, string decision, string by, string reason)
    {
        var payload = JsonSerializer.Serialize(new { proposalId, decision, by, reason, at = DateTimeOffset.UtcNow });
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = fixture.KafkaBootstrap }).Build();
        var headers = new Headers
        {
            { CeHeaders.SpecVersion, Encoding.UTF8.GetBytes("1.0") },
            { CeHeaders.Id, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) },
            { CeHeaders.Source, Encoding.UTF8.GetBytes("/vigil/console") },
            { CeHeaders.Type, Encoding.UTF8.GetBytes(Topics.DecisionType) },
            { CeHeaders.ContentType, Encoding.UTF8.GetBytes("application/json") },
        };
        await producer.ProduceAsync(Topics.Decisions, new Message<string, string> { Key = proposalId, Value = payload, Headers = headers }, Ct);
    }

    private async Task<IncidentRecord> WaitForStateAsync(string id, IncidentState state)
    {
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            var incident = await Store.GetIncidentAsync(id, Ct);
            if (incident?.State == state)
            {
                return incident;
            }

            await Task.Delay(100, Ct);
        }

        throw new TimeoutException($"incident {id} did not reach {state}; it is {(await Store.GetIncidentAsync(id, Ct))?.State}");
    }

    private async Task<long> OutboxCountAsync(string id, string type)
    {
        await using var conn = new NpgsqlConnection(fixture.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = new NpgsqlCommand("SELECT count(*) FROM outbox WHERE message_key = @i AND ce_type = @t", conn);
        cmd.Parameters.AddWithValue("i", id);
        cmd.Parameters.AddWithValue("t", type);
        return (long)(await cmd.ExecuteScalarAsync(Ct))!;
    }

    private async Task<List<(string Actor, string Event)>> AuditEventsAsync(string id)
    {
        await using var conn = new NpgsqlConnection(fixture.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = new NpgsqlCommand("SELECT actor, event FROM audit_log WHERE incident_id = @i ORDER BY id", conn);
        cmd.Parameters.AddWithValue("i", id);
        await using var r = await cmd.ExecuteReaderAsync(Ct);
        var list = new List<(string, string)>();
        while (await r.ReadAsync(Ct))
        {
            list.Add((r.GetString(0), r.GetString(1)));
        }

        return list;
    }
}
