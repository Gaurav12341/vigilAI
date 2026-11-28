using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Vigil.Contracts;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Workflow;

namespace Vigil.Orchestrator.Tests;

/// <summary>
/// The incident workflow (Agent Framework + Postgres checkpoints) against the fake agent:
/// happy path, crash/resume without duplicates, re-attach by contextId, budgets, agent failure.
/// </summary>
[Collection(nameof(OrchestratorIntegration))]
public sealed class WorkflowTests(OrchestratorFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IncidentStore Store => fixture.Services.GetRequiredService<IncidentStore>();

    private IncidentRunner Runner => fixture.Services.GetRequiredService<IncidentRunner>();

    [Fact]
    public async Task InvestigationEndsAwaitingApprovalWithDiagnosisProposalAndAllSteps()
    {
        var id = await NewIncidentAsync();
        fixture.Agent.Script(id, new AgentScript(Steps: 4));

        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        var incident = await Store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.AwaitingApproval, incident!.State);
        Assert.Contains("\"oom\"", incident.DiagnosisJson, StringComparison.Ordinal);
        var steps = await Store.ListStepsAsync(id, Ct);
        Assert.Equal(7, steps.Count);
        Assert.Equal("orch:triage", steps[0].StepId);
        Assert.Equal("orch:proposal", steps[^1].StepId);
        for (var n = 1; n <= 4; n++)
        {
            Assert.StartsWith("rca-agent:", steps[n].StepId, StringComparison.Ordinal);
            Assert.EndsWith($":step-{n:D4}", steps[n].StepId, StringComparison.Ordinal);
        }
        var states = (await Store.ListTransitionsAsync(id, Ct)).Select(t => t.ToState);
        Assert.Equal(["Detected", "Triaging", "Investigating", "Proposed", "AwaitingApproval"], states);
        Assert.Equal(4000, incident.LlmTokensUsed);
        Assert.Equal(1, fixture.Agent.StartCalls[id]);
    }

    [Fact]
    public async Task KillMidInvestigationResumesFromCheckpointWithoutDuplicates()
    {
        var id = await NewIncidentAsync();
        fixture.Agent.Script(id, new AgentScript(Steps: 6));

        // "Kill" the orchestrator once the agent has produced some steps.
        using (var kill = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var run = Runner.RunOnceAsync(id, kill.Token);
            while (fixture.Agent.Delivered(id) < 3)
            {
                await Task.Delay(20, Ct);
            }

            await kill.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
        }

        var midway = await Store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.Investigating, midway!.State);
        Assert.True(await CheckpointCountAsync(id) >= 1, "a checkpoint must exist after triage");
        var stepsBefore = (await Store.ListStepsAsync(id, Ct)).Count;

        // A new "process" resumes from the latest checkpoint.
        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        var incident = await Store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.AwaitingApproval, incident!.State);
        Assert.Equal(1, fixture.Agent.StartCalls[id]); // re-attached, never re-sent
        var steps = await Store.ListStepsAsync(id, Ct);
        Assert.Equal(steps.Count, steps.Select(s => s.StepId).Distinct().Count());
        Assert.Equal(1 + 6 + 2, steps.Count);
        Assert.True(steps.Count > stepsBefore);
        Assert.Equal(steps.Count, await OutboxCountAsync(id, "dev.vigil.agent-step.v1")); // one event per step
        var states = (await Store.ListTransitionsAsync(id, Ct)).Select(t => t.ToState);
        Assert.Equal(["Detected", "Triaging", "Investigating", "Proposed", "AwaitingApproval"], states); // no repeated transitions
        var task = await Store.GetAgentTaskAsync(id, InvestigateExecutor.StepId, Ct);
        Assert.Equal(1, task!.AttachCount);
    }

    [Fact]
    public async Task CrashBeforeTaskIdWasSavedReattachesByContextId()
    {
        var id = await NewIncidentAsync();
        fixture.Agent.Script(id, new AgentScript(Steps: 5));
        using (var kill = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var run = Runner.RunOnceAsync(id, kill.Token);
            while (fixture.Agent.Delivered(id) < 2)
            {
                await Task.Delay(20, Ct);
            }

            await kill.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
        }

        // Simulate dying between the A2A send and saving the task id.
        await ExecAsync("UPDATE agent_tasks SET task_id = NULL, state = 'sending' WHERE incident_id = @i", id);

        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        Assert.Equal(IncidentState.AwaitingApproval, (await Store.GetIncidentAsync(id, Ct))!.State);
        Assert.Equal(1, fixture.Agent.StartCalls[id]);
        Assert.True(fixture.Agent.FindCalls[$"{id}:investigate"] >= 2);
    }

    [Fact]
    public async Task AgentThatLostItsTaskIsSentAgain()
    {
        var id = await NewIncidentAsync();
        fixture.Agent.Script(id, new AgentScript(Steps: 2, ForgetTasks: true));
        var run = Runner.RunOnceAsync(id, Ct);
        while (fixture.Agent.StartCalls.GetValueOrDefault(id) < 2)
        {
            await Task.Delay(20, Ct);
        }

        // From now on new tasks are kept, so the next re-send completes.
        fixture.Agent.Script(id, new AgentScript(Steps: 2));
        Assert.Null(await run.WaitAsync(TimeSpan.FromSeconds(60), Ct));
        Assert.True(fixture.Agent.StartCalls[id] >= 2);
        Assert.Equal(IncidentState.AwaitingApproval, (await Store.GetIncidentAsync(id, Ct))!.State);
    }

    [Fact]
    public async Task ExhaustedWallTimeBudgetEscalatesAndCancelsTheAgentTask()
    {
        var id = await NewIncidentAsync(wallTime: TimeSpan.FromSeconds(2));
        fixture.Agent.Script(id, new AgentScript(NeverFinish: true));

        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        var incident = await Store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.Escalated, incident!.State);
        Assert.Contains("wall-time budget", incident.EscalationReason, StringComparison.Ordinal);
        Assert.Equal(1, fixture.Agent.CancelCalls[id]);
        Assert.Contains(await Store.ListStepsAsync(id, Ct), s => s.StepId == "orch:escalated");
    }

    [Fact]
    public async Task FailedAgentTaskEscalatesWithItsReason()
    {
        var id = await NewIncidentAsync();
        fixture.Agent.Script(id, new AgentScript(Steps: 2, Fail: true));

        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        var incident = await Store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.Escalated, incident!.State);
        Assert.Contains("LLM provider unavailable", incident.EscalationReason, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SkillWithoutAnAgentEscalates()
    {
        var id = await NewIncidentAsync(skill: Skill.Dlq);

        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        var incident = await Store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.Escalated, incident!.State);
        Assert.False(fixture.Agent.StartCalls.ContainsKey(id));
    }

    [Fact]
    public async Task ResumingAFinishedIncidentDoesNothing()
    {
        var id = await NewIncidentAsync();
        Assert.Null(await Runner.RunOnceAsync(id, Ct));
        var steps = (await Store.ListStepsAsync(id, Ct)).Count;

        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        Assert.Equal(steps, (await Store.ListStepsAsync(id, Ct)).Count);
        Assert.Equal(1, fixture.Agent.StartCalls[id]);
    }

    [Fact]
    public async Task CheckpointFromAnOlderWorkflowGraphEscalatesInsteadOfRetrying()
    {
        var id = await NewIncidentAsync();
        // Simulate a checkpoint written by a different (older) graph for this incident.
        var oldGraph = new Microsoft.Agents.AI.Workflows.WorkflowBuilder(
            Microsoft.Extensions.DependencyInjection.ActivatorUtilities.CreateInstance<TriageExecutor>(fixture.Services)).WithName("old").Build();
        var manager = Microsoft.Agents.AI.Workflows.CheckpointManager.CreateJson(
            fixture.Services.GetRequiredService<PostgresCheckpointStore>(), new System.Text.Json.JsonSerializerOptions(System.Text.Json.JsonSerializerDefaults.Web));
        await using (var old = await Microsoft.Agents.AI.Workflows.InProcessExecution.RunStreamingAsync(oldGraph, new IncidentStarted(id), manager, id, Ct))
        {
            await foreach (var _ in old.WatchStreamAsync(blockOnPendingRequest: false, Ct))
            {
            }
        }

        Assert.Null(await Runner.RunOnceAsync(id, Ct));

        var incident = await Store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.Escalated, incident!.State);
        Assert.Contains("incompatible checkpoint", incident.EscalationReason, StringComparison.Ordinal);
        Assert.False(fixture.Agent.StartCalls.ContainsKey(id));
    }

    private async Task<string> NewIncidentAsync(Skill skill = Skill.Rca, TimeSpan? wallTime = null)
    {
        var unique = Guid.NewGuid().ToString("N");
        var signal = new Signal
        {
            SignalId = "sig-" + unique[..20],
            Source = SignalSource.Alertmanager,
            Kind = "ShopflowMemoryHigh",
            Labels = new Dictionary<string, string> { ["alertname"] = "ShopflowMemoryHigh", ["service"] = "shopflow", ["test"] = unique },
            FirstSeen = DateTimeOffset.UtcNow,
            Fingerprint = unique[..16],
        };
        var result = await Store.OpenIncidentAsync("test", "ce-" + unique, signal, skill, wallTime ?? TimeSpan.FromMinutes(5), null, Ct);
        Assert.Equal(OpenIncidentOutcome.Opened, result.Outcome);
        return result.IncidentId!;
    }

    private async Task<long> CheckpointCountAsync(string id) =>
        (long)(await ScalarAsync("SELECT count(*) FROM workflow_checkpoints WHERE session_id = @i", id))!;

    private async Task<long> OutboxCountAsync(string id, string type) =>
        (long)(await ScalarAsync($"SELECT count(*) FROM outbox WHERE message_key = @i AND ce_type = '{type}'", id))!;

    private async Task<object?> ScalarAsync(string sql, string id)
    {
        await using var conn = new NpgsqlConnection(fixture.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("i", id);
        return await cmd.ExecuteScalarAsync(Ct);
    }

    private async Task ExecAsync(string sql, string id)
    {
        await using var conn = new NpgsqlConnection(fixture.ConnectionString);
        await conn.OpenAsync(Ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("i", id);
        await cmd.ExecuteNonQueryAsync(Ct);
    }
}
