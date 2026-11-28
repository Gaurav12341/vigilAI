using System.Globalization;
using System.Text.Json;
using Npgsql;
using Vigil.Contracts;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Messaging;
using Vigil.Orchestrator.Telemetry;
using static Vigil.Orchestrator.Persistence.IncidentStore;

namespace Vigil.Orchestrator.Persistence;

public sealed record ProposalRecord(string ProposalId, string IncidentId, string Payload);

public sealed record DecisionRecord(string ProposalId, ApprovalDecisionDecision Decision, string By, string Reason, DateTimeOffset At);

public sealed record ActionRunRecord(string ProposalId, string IncidentId, string Phase, string? SnapshotJson, DateTimeOffset? AppliedAt, string? ResultJson);

public enum DecisionOutcome
{
    Recorded,
    DuplicateEvent,
    AlreadyDecided,
    UnknownProposal,
}

public sealed record RecordDecisionResult(DecisionOutcome Outcome, string? IncidentId);

/// <summary>Executor phases, in order. A run only ever moves forward.</summary>
public static class ActionPhase
{
    public const string Started = "started";
    public const string DryRunOk = "dry_run_ok";
    public const string Applying = "applying";
    public const string Applied = "applied";
    public const string Verified = "verified";
    public const string RolledBack = "rolled_back";
    public const string Failed = "failed";

    public static bool IsFinal(string phase) => phase is Verified or RolledBack or Failed;
}

/// <summary>
/// Postgres persistence for Phase 4: proposals, approval decisions, executor runs and the audit
/// log. Like <see cref="IncidentStore"/>, every write that has an event writes it to the outbox in
/// the same transaction, and every write is idempotent.
/// </summary>
public sealed class RemediationStore(NpgsqlDataSource db, ContractValidator contracts)
{
    public const string OrchestratorActor = "orchestrator";

    // ------------------------------------------------------------------ proposals

    /// <summary>Stores the proposal and publishes it on vigil.proposals.v1, once.</summary>
    public async Task<string> CreateProposalAsync(RemediationProposal proposal, CancellationToken ct)
    {
        var payload = contracts.Serialize(proposal);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var inserted = await ExecAsync(conn, tx, """
            INSERT INTO proposals (proposal_id, incident_id, action, risk, payload)
            VALUES (@p, @i, @a, @r, @payload)
            ON CONFLICT (proposal_id) DO NOTHING
            """, ct,
            ("p", proposal.ProposalId), ("i", proposal.IncidentId), ("a", Wire(proposal.Action)), ("r", Wire(proposal.Risk)), ("payload", payload));
        if (inserted > 0)
        {
            await InsertOutboxAsync(conn, tx, new OutboxMessage(
                proposal.ProposalId + ":proposal", Topics.Proposals, proposal.IncidentId, Topics.ProposalType, proposal.IncidentId, payload,
                OrchestratorTelemetry.CurrentTraceParent()), ct);
            await AuditAsync(conn, tx, OrchestratorActor, proposal.IncidentId, proposal.ProposalId, "proposal.created",
                new { action = Wire(proposal.Action), risk = Wire(proposal.Risk), proposal.Params }, ct);
        }

        await tx.CommitAsync(ct);
        return proposal.ProposalId;
    }

    public async Task<ProposalRecord?> GetProposalForIncidentAsync(string incidentId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT proposal_id, payload FROM proposals WHERE incident_id = @i", ("i", incidentId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct) ? new ProposalRecord(r.GetString(0), incidentId, r.GetString(1)) : null;
    }

    public RemediationProposal ParseProposal(ProposalRecord record) => contracts.Parse<RemediationProposal>(record.Payload);

    // ------------------------------------------------------------------ decisions

    /// <summary>
    /// Records a decision from vigil.decisions.v1: dedupes on the CloudEvents id, and the first
    /// decision for a proposal wins. A second, different decision is audited and ignored.
    /// </summary>
    public async Task<RecordDecisionResult> RecordDecisionAsync(string consumer, string ceId, ApprovalDecision decision, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        if (await ExecAsync(conn, tx, "INSERT INTO processed_events (consumer, event_id) VALUES (@c, @e) ON CONFLICT DO NOTHING", ct, ("c", consumer), ("e", ceId)) == 0)
        {
            return new RecordDecisionResult(DecisionOutcome.DuplicateEvent, null);
        }

        var incidentId = await ScalarAsync<string?>(conn, tx, "SELECT incident_id FROM proposals WHERE proposal_id = @p", ct, ("p", decision.ProposalId));
        if (incidentId is null)
        {
            await AuditAsync(conn, tx, decision.By, null, decision.ProposalId, "decision.unknown_proposal", new { ceId, decision = Wire(decision.Decision) }, ct);
            await tx.CommitAsync(ct);
            return new RecordDecisionResult(DecisionOutcome.UnknownProposal, null);
        }

        var outcome = await InsertDecisionAsync(conn, tx, ceId, incidentId, decision, ct);
        await tx.CommitAsync(ct);
        return new RecordDecisionResult(outcome, incidentId);
    }

    /// <summary>A policy (AUTO_APPROVE) decision: recorded and published like a human one.</summary>
    public async Task<DecisionOutcome> RecordPolicyDecisionAsync(string incidentId, ApprovalDecision decision, CancellationToken ct)
    {
        var payload = contracts.Serialize(decision);
        var ceId = decision.ProposalId + ":policy-decision";
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var outcome = await InsertDecisionAsync(conn, tx, ceId, incidentId, decision, ct);
        if (outcome == DecisionOutcome.Recorded)
        {
            await InsertOutboxAsync(conn, tx, new OutboxMessage(ceId, Topics.Decisions, incidentId, Topics.DecisionType, decision.ProposalId, payload,
                OrchestratorTelemetry.CurrentTraceParent()), ct);
        }

        await tx.CommitAsync(ct);
        return outcome;
    }

    private static async Task<DecisionOutcome> InsertDecisionAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string ceId, string incidentId, ApprovalDecision d, CancellationToken ct)
    {
        var inserted = await ExecAsync(conn, tx, """
            INSERT INTO approval_decisions (proposal_id, decision, decided_by, reason, decided_at, ce_id)
            VALUES (@p, @d, @by, @r, @at, @ce)
            ON CONFLICT (proposal_id) DO NOTHING
            """, ct,
            ("p", d.ProposalId), ("d", Wire(d.Decision)), ("by", d.By), ("r", d.Reason ?? string.Empty), ("at", d.At), ("ce", ceId));
        var recorded = inserted > 0;
        await AuditAsync(conn, tx, d.By, incidentId, d.ProposalId, recorded ? "decision." + Wire(d.Decision) : "decision.ignored_already_decided",
            new { ceId, reason = d.Reason }, ct);
        return recorded ? DecisionOutcome.Recorded : DecisionOutcome.AlreadyDecided;
    }

    public async Task<DecisionRecord?> GetDecisionAsync(string proposalId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT decision, decided_by, reason, decided_at FROM approval_decisions WHERE proposal_id = @p", ("p", proposalId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct)
            ? new DecisionRecord(proposalId, r.GetString(0) == "approved" ? ApprovalDecisionDecision.Approved : ApprovalDecisionDecision.Rejected,
                r.GetString(1), r.GetString(2), r.GetFieldValue<DateTimeOffset>(3))
            : null;
    }

    // ------------------------------------------------------------------ executor runs

    public async Task<ActionRunRecord?> GetActionRunAsync(string proposalId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT incident_id, phase, snapshot::text, applied_at, result FROM action_runs WHERE proposal_id = @p", ("p", proposalId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct)
            ? new ActionRunRecord(proposalId, r.GetString(0), r.GetString(1), r.IsDBNull(2) ? null : r.GetString(2),
                r.IsDBNull(3) ? null : r.GetFieldValue<DateTimeOffset>(3), r.IsDBNull(4) ? null : r.GetString(4))
            : null;
    }

    /// <summary>Creates the run row with the pre-change snapshot (once; a replay keeps the first snapshot).</summary>
    public async Task<ActionRunRecord> StartActionRunAsync(string proposalId, string incidentId, ActionType action, string snapshotJson, CancellationToken ct)
    {
        await using (var conn = await db.OpenConnectionAsync(ct))
        await using (var tx = await conn.BeginTransactionAsync(ct))
        {
            var inserted = await ExecAsync(conn, tx, """
                INSERT INTO action_runs (proposal_id, incident_id, action, phase, snapshot)
                VALUES (@p, @i, @a, @ph, @s::jsonb)
                ON CONFLICT (proposal_id) DO NOTHING
                """, ct, ("p", proposalId), ("i", incidentId), ("a", Wire(action)), ("ph", ActionPhase.Started), ("s", snapshotJson));
            if (inserted > 0)
            {
                await AuditAsync(conn, tx, OrchestratorActor, incidentId, proposalId, "executor.started", JsonDocument.Parse(snapshotJson).RootElement, ct);
            }

            await tx.CommitAsync(ct);
        }

        return (await GetActionRunAsync(proposalId, ct))!;
    }

    public async Task SetPhaseAsync(string proposalId, string incidentId, string phase, object? detail, CancellationToken ct, bool markApplied = false)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await ExecAsync(conn, tx, """
            UPDATE action_runs SET phase = @ph, updated_at = now(),
                applied_at = CASE WHEN @mark THEN COALESCE(applied_at, now()) ELSE applied_at END
            WHERE proposal_id = @p
            """, ct, ("ph", phase), ("mark", markApplied), ("p", proposalId));
        await AuditAsync(conn, tx, OrchestratorActor, incidentId, proposalId, "executor." + phase, detail ?? new { }, ct);
        await tx.CommitAsync(ct);
    }

    /// <summary>Final phase + the ActionResult on vigil.actions.v1, in one transaction, once.</summary>
    public async Task FinishActionRunAsync(string incidentId, ActionType action, string phase, ActionResult result, CancellationToken ct)
    {
        var payload = contracts.Serialize(result);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        // Rejections before a snapshot exists have no run row yet.
        await ExecAsync(conn, tx, """
            INSERT INTO action_runs (proposal_id, incident_id, action, phase, result)
            VALUES (@p, @i, @a, @ph, @r)
            ON CONFLICT (proposal_id) DO UPDATE SET phase = EXCLUDED.phase, result = EXCLUDED.result, updated_at = now()
            WHERE action_runs.result IS NULL
            """, ct, ("p", result.ProposalId), ("i", incidentId), ("a", Wire(action)), ("ph", phase), ("r", payload));
        await InsertOutboxAsync(conn, tx, new OutboxMessage(result.ProposalId + ":action-result", Topics.Actions, incidentId, Topics.ActionResultType, result.ProposalId,
            payload, OrchestratorTelemetry.CurrentTraceParent()), ct);
        await AuditAsync(conn, tx, OrchestratorActor, incidentId, result.ProposalId, "executor.result",
            new { status = Wire(result.Status), result.RolledBack, passed = result.Verification.Passed, result.Verification.Detail }, ct);
        await tx.CommitAsync(ct);
    }

    // ------------------------------------------------------------------ audit

    public async Task<IReadOnlyList<object>> ListAuditAsync(string incidentId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT id, at, actor, proposal_id, event, detail::text FROM audit_log WHERE incident_id = @i ORDER BY id", ("i", incidentId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<object>();
        while (await r.ReadAsync(ct))
        {
            list.Add(new
            {
                id = r.GetInt64(0),
                at = r.GetFieldValue<DateTimeOffset>(1),
                actor = r.GetString(2),
                proposalId = r.IsDBNull(3) ? null : r.GetString(3),
                @event = r.GetString(4),
                detail = JsonDocument.Parse(r.GetString(5)).RootElement,
            });
        }

        return list;
    }

    private static Task<int> AuditAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string actor, string? incidentId, string? proposalId, string evt, object detail, CancellationToken ct) =>
        ExecAsync(conn, tx, "INSERT INTO audit_log (actor, incident_id, proposal_id, event, detail) VALUES (@a, @i, @p, @e, @d::jsonb)", ct,
            ("a", actor), ("i", (object?)incidentId ?? DBNull.Value), ("p", (object?)proposalId ?? DBNull.Value), ("e", evt),
            ("d", JsonSerializer.Serialize(detail, AuditJson)));

    private static readonly JsonSerializerOptions AuditJson = new(JsonSerializerDefaults.Web);

    internal static string Invariant(double v) => v.ToString("G6", CultureInfo.InvariantCulture);
}
