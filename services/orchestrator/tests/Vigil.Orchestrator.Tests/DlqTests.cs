extern alias shopflow;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Vigil.Contracts;
using Vigil.Dlq;
using Vigil.Orchestrator.Dlq;
using Vigil.Orchestrator.Ingest;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Workflow;
using static Vigil.Dlq.Tests.DlqTestData;
using OrderParser = shopflow::Shopflow.Messaging.OrderPlacedSerializer;

namespace Vigil.Orchestrator.Tests;

/// <summary>
/// Phase 5 on the real host (Postgres + Kafka): dead letters → watcher claim → dlq-agent (scripted
/// fixes) → replay_dlq proposal → approval → replay through the ledger → verified; with crashes
/// before and after a batch reaches Kafka, and the "zero duplicate replays" property checked by
/// reading the target topic back.
/// </summary>
[Collection(nameof(OrchestratorIntegration))]
public sealed class DlqTests(OrchestratorFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IncidentStore Store => fixture.Services.GetRequiredService<IncidentStore>();

    private RemediationStore Remediation => fixture.Services.GetRequiredService<RemediationStore>();

    private DlqStore Dlq => fixture.Services.GetRequiredService<DlqStore>();

    private DlqWatcher Watcher => fixture.Services.GetRequiredService<DlqWatcher>();

    private IncidentRunner Runner => fixture.Services.GetRequiredService<IncidentRunner>();

    [Fact]
    public async Task DeadLettersAreTriagedApprovedReplayedOnceAndVerified()
    {
        var (dlq, target) = Pair("dlqtest-a");
        var messages = await SeedAsync(dlq, drift: 35, invalid: 12);
        ScriptFixes(dlq, messages);

        var signalId = await Watcher.TickAsync(dlq, target, Ct);
        Assert.NotNull(signalId);
        Assert.Null(await Watcher.TickAsync(dlq, target, Ct)); // nothing new; the claim is not repeated

        var incident = await WaitForIncidentAsync(dlq, IncidentState.AwaitingApproval);
        Assert.Equal(Skill.Dlq, incident.Skill);
        var input = fixture.Agent.Inputs[incident.IncidentId];
        Assert.Equal((dlq, target, "shopflow", target), (input.GetProperty("dlqTopic").GetString(), input.GetProperty("targetTopic").GetString(),
            input.GetProperty("consumerSchema").GetProperty("group").GetString(), input.GetProperty("consumerSchema").GetProperty("artifactId").GetString()));

        var proposal = Remediation.ParseProposal((await Remediation.GetProposalForIncidentAsync(incident.IncidentId, Ct))!);
        Assert.Equal(ActionType.ReplayDlq, proposal.Action);
        Assert.Equal("0:0-47", proposal.Params["ranges"]);
        Assert.Equal(Risk.Medium, proposal.Risk);
        Assert.Empty(await ReadTargetAsync(target)); // nothing happens before approval

        await ApproveAsync(incident.IncidentId, proposal.ProposalId);
        await WaitForStateAsync(incident.IncidentId, IncidentState.Resolved);

        var replayed = await ReadTargetAsync(target);
        AssertExactlyOnce(replayed, expected: 35);
        Assert.All(replayed, r => OrderParser.Parse(Encoding.UTF8.GetBytes(r.Value))); // shopflow's consumer accepts every replay
        Assert.All(replayed, r => Assert.Equal(incident.IncidentId, r.Headers[DlqHeaders.ReplayIncident]));
        Assert.All(replayed, r => Assert.DoesNotContain(DlqHeaders.ErrorType, r.Headers.Keys));

        var ledger = await Dlq.SummaryAsync(proposal.ProposalId, Ct);
        Assert.Equal(35, ledger[("replay", LedgerStatus.Produced)]);
        Assert.Equal(12, ledger[("quarantine", LedgerStatus.Quarantined)]);
        var result = JsonDocument.Parse((await Remediation.GetActionRunAsync(proposal.ProposalId, Ct))!.ResultJson!).RootElement;
        Assert.Equal("succeeded", result.GetProperty("status").GetString());
        Assert.Contains("replayed 35, quarantined 12", result.GetProperty("verification").GetProperty("detail").GetString(), StringComparison.Ordinal);
        Assert.Contains(fixture.Metrics.Queries, q => q.Contains($"replay_incident=\"{incident.IncidentId}\"", StringComparison.Ordinal));

        // Running the executor again (a replayed workflow step) sends nothing.
        var executor = fixture.Services.GetRequiredService<Executor.RemediationExecutor>();
        Assert.Equal(IncidentState.Resolved, await executor.ExecuteAsync(proposal, Ct));
        AssertExactlyOnce(await ReadTargetAsync(target), expected: 35);
    }

    [Fact]
    public async Task CrashesBeforeAndAfterABatchReachesKafkaNeverDuplicateAReplay()
    {
        var (dlq, target) = Pair("dlqtest-b");
        var messages = await SeedAsync(dlq, drift: 45, invalid: 0);
        ScriptFixes(dlq, messages);
        // Batches of 10: batch 2 is lost before Kafka sees it, batch 4 is delivered but not recorded.
        fixture.DlqKafka.CrashOn(target, 2, ReplayCrash.BeforeProduce);
        fixture.DlqKafka.CrashOn(target, 4, ReplayCrash.AfterProduce);

        Assert.NotNull(await Watcher.TickAsync(dlq, target, Ct));
        var incident = await WaitForIncidentAsync(dlq, IncidentState.AwaitingApproval);
        var proposal = Remediation.ParseProposal((await Remediation.GetProposalForIncidentAsync(incident.IncidentId, Ct))!);
        await ApproveAsync(incident.IncidentId, proposal.ProposalId);
        await WaitForStateAsync(incident.IncidentId, IncidentState.Resolved, seconds: 90);

        AssertExactlyOnce(await ReadTargetAsync(target), expected: 45);
        Assert.True(fixture.DlqKafka.FindCalls.GetValueOrDefault(target) >= 2, "in-doubt batches were looked up in the target topic");
        var audit = await AuditAsync(incident.IncidentId);
        Assert.Contains("executor.applied", audit);
    }

    [Fact]
    public async Task WatcherClaimsEachMessageOnceAndWaitsForTheOpenIncident()
    {
        var (dlq, target) = Pair("dlqtest-c");
        var first = await SeedAsync(dlq, drift: 5, invalid: 0);
        fixture.Agent.Script(dlq, new AgentScript(Steps: 1, NeverFinish: true));

        Assert.NotNull(await Watcher.TickAsync(dlq, target, Ct));
        var incident = await WaitForIncidentAsync(dlq, IncidentState.Investigating);

        await SeedAsync(dlq, drift: 3, invalid: 0, firstSeed: 100);
        Assert.Null(await Watcher.TickAsync(dlq, target, Ct)); // incident still open: the new messages wait

        await Store.TransitionAsync(incident.IncidentId, IncidentStore.InFlight, IncidentState.Escalated, "test", Ct, escalationReason: "test");
        var second = await Watcher.TickAsync(dlq, target, Ct);
        Assert.NotNull(second);
        Assert.Equal(new[] { new OffsetRange(0, 0, 5) }, await Dlq.ClaimsAsync(incident.SignalId, Ct));
        Assert.Equal(new[] { new OffsetRange(0, 5, 8) }, await Dlq.ClaimsAsync(second, Ct));
        Assert.Equal(5, first.Count);
    }

    [Fact]
    public async Task AllClustersNeedingAHumanEscalatesWithoutAProposal()
    {
        var (dlq, target) = Pair("dlqtest-d");
        var messages = await SeedAsync(dlq, drift: 4, invalid: 0);
        var fix = DriftFix(ErrorSignature.Compute(messages[0]));
        fix.FixType = DlqFixFixType.SchemaEvolution;
        fix.Transform.Clear();
        fixture.Agent.Script(dlq, new AgentScript(Steps: 1, Results: [("fix-1", Serialize(fix))]));

        Assert.NotNull(await Watcher.TickAsync(dlq, target, Ct));
        var incident = await WaitForIncidentAsync(dlq, IncidentState.Escalated);

        Assert.Contains("needs a human", incident.EscalationReason, StringComparison.Ordinal);
        Assert.Null(await Remediation.GetProposalForIncidentAsync(incident.IncidentId, Ct));
        Assert.Single(await Dlq.FixesAsync(incident.IncidentId, Ct));
    }

    // ------------------------------------------------------------------ helpers

    private static (string Dlq, string Target) Pair(string name) => (name + ".dlq", name + ".v1");

    /// <summary>Writes shopflow-style dead letters (payload + x-* headers) to the DLQ topic.</summary>
    private async Task<List<DlqMessage>> SeedAsync(string dlq, int drift, int invalid, int firstSeed = 0)
    {
        var messages = Enumerable.Range(firstSeed, drift).Select(i => DeadLetter(i, Drifted(i)))
            .Concat(Enumerable.Range(firstSeed + drift, invalid).Select(i => DeadLetter(i, Invalid(i)))).ToList();
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = fixture.KafkaBootstrap }).Build();
        foreach (var m in messages)
        {
            var headers = new Headers();
            foreach (var (k, v) in m.Headers)
            {
                headers.Add(k, Encoding.UTF8.GetBytes(v));
            }

            await producer.ProduceAsync(dlq, new Message<string, string> { Key = m.Key!, Value = m.Value!, Headers = headers }, Ct);
        }

        return messages;
    }

    /// <summary>What dlq-agent returns for shopflow's two poison variants.</summary>
    private void ScriptFixes(string dlq, List<DlqMessage> messages)
    {
        var drift = DriftFix(ErrorSignature.Compute(messages[0]));
        drift.Topic = dlq;
        var results = new List<(string, string)> { ("fix-1", Serialize(drift)) };
        var invalid = messages.FirstOrDefault(m => m.Header(DlqHeaders.ErrorType) == "validation");
        if (invalid is not null)
        {
            var quarantine = DriftFix(ErrorSignature.Compute(invalid));
            quarantine.FixId = "fix-2";
            quarantine.Topic = dlq;
            quarantine.Classification = DlqClassification.InvalidPayload;
            quarantine.FixType = DlqFixFixType.Quarantine;
            quarantine.Transform.Clear();
            results.Add(("fix-2", Serialize(quarantine)));
        }

        fixture.Agent.Script(dlq, new AgentScript(Steps: 2, Results: results));
    }

    private static readonly JsonSerializerOptions WebJson = new(JsonSerializerDefaults.Web);

    private static string Serialize(DlqFix fix) => JsonSerializer.Serialize(fix, WebJson);

    private static void AssertExactlyOnce(IReadOnlyList<(string Value, Dictionary<string, string> Headers)> replayed, int expected)
    {
        var ids = replayed.Select(r => r.Headers[DlqHeaders.ReplayId]).ToList();
        Assert.Equal(expected, ids.Count);
        Assert.Equal(expected, ids.Distinct(StringComparer.Ordinal).Count()); // zero duplicate replays
    }

    private async Task<List<(string Value, Dictionary<string, string> Headers)>> ReadTargetAsync(string topic)
    {
        var kafka = new DlqKafka(Microsoft.Extensions.Options.Options.Create(new OrchestratorOptions { KafkaBootstrap = fixture.KafkaBootstrap }));
        var marks = await kafka.WatermarksAsync(topic, Ct);
        var all = await kafka.ReadAsync(topic, [.. marks.Select(w => new OffsetRange(w.Partition, w.Low, w.High))], 100_000, Ct);
        return [.. all.Select(m => (m.Value!, new Dictionary<string, string>(m.Headers, StringComparer.Ordinal)))];
    }

    private async Task ApproveAsync(string incidentId, string proposalId)
    {
        await Remediation.RecordDecisionAsync("test", "ce-" + Guid.NewGuid().ToString("N"), new ApprovalDecision
        {
            ProposalId = proposalId,
            Decision = ApprovalDecisionDecision.Approved,
            By = "alice",
            Reason = "test",
            At = DateTimeOffset.UtcNow,
        }, Ct);
        Runner.Enqueue(incidentId);
    }

    private async Task<IncidentRecord> WaitForIncidentAsync(string dlq, IncidentState state, int seconds = 60)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        IncidentRecord? found = null;
        while (DateTime.UtcNow < deadline)
        {
            found = (await Store.ListIncidentsAsync(500, Ct)).Where(i => i.Kind == dlq).OrderByDescending(i => i.CreatedAt).FirstOrDefault();
            if (found?.State == state)
            {
                return found;
            }

            await Task.Delay(100, Ct);
        }

        throw new TimeoutException($"no {state} incident for {dlq}; latest is {found?.IncidentId} in {found?.State} ({found?.EscalationReason})");
    }

    private async Task WaitForStateAsync(string id, IncidentState state, int seconds = 60)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        while (DateTime.UtcNow < deadline)
        {
            var incident = await Store.GetIncidentAsync(id, Ct);
            if (incident?.State == state)
            {
                return;
            }

            if (incident is not null && IncidentStore.Terminal.Contains(incident.State))
            {
                break;
            }

            await Task.Delay(100, Ct);
        }

        var now = await Store.GetIncidentAsync(id, Ct);
        throw new TimeoutException($"incident {id} did not reach {state}; it is {now?.State} ({now?.EscalationReason}); transitions: " +
            string.Join(" → ", (await Store.ListTransitionsAsync(id, Ct)).Select(t => $"{t.ToState}({t.Reason})")));
    }

    private async Task<List<string>> AuditAsync(string incidentId)
    {
        await using var conn = new NpgsqlConnection(fixture.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = new NpgsqlCommand("SELECT event FROM audit_log WHERE incident_id = @i ORDER BY id", conn);
        cmd.Parameters.AddWithValue("i", incidentId);
        await using var r = await cmd.ExecuteReaderAsync(Ct);
        var list = new List<string>();
        while (await r.ReadAsync(Ct))
        {
            list.Add(r.GetString(0));
        }

        return list;
    }
}
