using System.Globalization;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using Vigil.Contracts;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Messaging;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Persistence;

public sealed record SignalRecord(
    string SignalId, string Fingerprint, string Source, string Kind,
    IReadOnlyDictionary<string, string> Labels, IReadOnlyDictionary<string, string> Annotations, DateTimeOffset FirstSeen);

public sealed record IncidentRecord(
    string IncidentId, string Fingerprint, Skill Skill, IncidentState State, string SignalId, int SignalCount,
    string Kind, string Source, IReadOnlyDictionary<string, string> Labels, IReadOnlyDictionary<string, string> Annotations,
    DateTimeOffset FirstSeen, string? TraceParent, string? DiagnosisJson, string? EscalationReason,
    int StepsUsed, int LlmTokensUsed, DateTimeOffset DeadlineAt, DateTimeOffset CreatedAt, DateTimeOffset UpdatedAt);

public sealed record StepRecord(long Seq, string StepId, string Agent, string Kind, string Summary, string TraceId, DateTimeOffset CreatedAt);

public sealed record TransitionRecord(int Seq, string? FromState, string ToState, string? Reason, DateTimeOffset At);

public sealed record AgentTaskRecord(string IncidentId, string StepId, string Agent, string ContextId, string? TaskId, string State, int AttachCount);

public enum OpenIncidentOutcome
{
    Opened,
    AttachedToOpen,
    DuplicateEvent,
}

public sealed record OpenIncidentResult(OpenIncidentOutcome Outcome, string? IncidentId);

public enum TransitionOutcome
{
    Applied,
    AlreadyInState,
    NotAllowed,
}

/// <summary>
/// Postgres persistence for ingest and the incident workflow. Every method that changes state
/// writes the matching CloudEvent to the outbox in the same transaction, so "persist, then
/// publish" holds even if the process dies between the two (CLAUDE.md §2.3, §6).
/// All writes are idempotent: replaying them after a restart changes nothing.
/// </summary>
public sealed class IncidentStore(NpgsqlDataSource db, ContractValidator contracts, TimeProvider clock)
{
    public static readonly IReadOnlySet<IncidentState> Terminal = new HashSet<IncidentState>
    {
        IncidentState.Resolved, IncidentState.Rejected, IncidentState.Failed, IncidentState.Escalated,
    };

    /// <summary>Every non-terminal state: resumed on startup, and the "from" set for Escalated/Failed.</summary>
    public static readonly IReadOnlySet<IncidentState> InFlight = new HashSet<IncidentState>
    {
        IncidentState.Detected, IncidentState.Triaging, IncidentState.Investigating, IncidentState.Proposed,
        IncidentState.AwaitingApproval, IncidentState.Executing, IncidentState.Verifying,
    };

    // ------------------------------------------------------------------ ingest

    /// <summary>
    /// Records an alert occurrence and queues its <see cref="Signal"/>. Returns false when it is a
    /// duplicate: the same occurrence again (same signal id) or the same fingerprint inside the
    /// dedupe window.
    /// </summary>
    public async Task<bool> AcceptSignalAsync(SignalRecord signal, TimeSpan dedupeWindow, string? traceParent, CancellationToken ct,
        Func<NpgsqlConnection, NpgsqlTransaction, CancellationToken, Task>? alsoInTransaction = null)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // Serialize concurrent deliveries of the same fingerprint.
        await ExecAsync(conn, tx, "SELECT pg_advisory_xact_lock(hashtext(@f))", ct, ("f", signal.Fingerprint));

        // A repeat inside the window is a duplicate, unless the fingerprint's incident was closed
        // after that earlier signal: then the alert firing again is a new occurrence.
        var recent = await ScalarAsync<long>(conn, tx, """
            SELECT count(*) FROM signals s
            WHERE s.fingerprint = @f AND s.received_at > @since
              AND NOT EXISTS (SELECT 1 FROM incidents i
                              WHERE i.fingerprint = @f AND i.state = ANY(@terminal) AND i.updated_at > s.received_at)
            """, ct,
            ("f", signal.Fingerprint), ("since", clock.GetUtcNow() - dedupeWindow), ("terminal", Terminal.Select(Wire).ToArray()));
        if (recent > 0)
        {
            return false;
        }

        var inserted = await ExecAsync(conn, tx, """
            INSERT INTO signals (signal_id, fingerprint, source, kind, labels, annotations, first_seen)
            VALUES (@id, @f, @source, @kind, @labels, @annotations, @first)
            ON CONFLICT (signal_id) DO NOTHING
            """, ct,
            ("id", signal.SignalId), ("f", signal.Fingerprint), ("source", signal.Source), ("kind", signal.Kind),
            ("labels", Jsonb(signal.Labels)), ("annotations", Jsonb(signal.Annotations)), ("first", signal.FirstSeen));
        if (inserted == 0)
        {
            return false;
        }

        var payload = contracts.Serialize(new Signal
        {
            SignalId = signal.SignalId,
            Source = JsonSerializer.Deserialize<SignalSource>($"\"{signal.Source}\"", EnumJson),
            Kind = signal.Kind,
            Labels = new Dictionary<string, string>(signal.Labels, StringComparer.Ordinal),
            FirstSeen = signal.FirstSeen,
            Fingerprint = signal.Fingerprint,
        });
        await InsertOutboxAsync(conn, tx, new OutboxMessage(signal.SignalId, Topics.Signals, signal.Fingerprint, Topics.SignalType, signal.Fingerprint, payload, traceParent), ct);
        if (alsoInTransaction is not null)
        {
            await alsoInTransaction(conn, tx, ct);
        }

        await tx.CommitAsync(ct);
        return true;
    }

    // ------------------------------------------------------------------ incidents

    /// <summary>
    /// Handles one <see cref="Signal"/> event: dedupes on the CloudEvents id, attaches it to the
    /// open incident with the same fingerprint, or opens a new incident in <c>Detected</c>.
    /// </summary>
    public async Task<OpenIncidentResult> OpenIncidentAsync(string consumer, string ceId, Signal signal, Skill skill, TimeSpan wallTime, string? traceParent, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        if (await ExecAsync(conn, tx, "INSERT INTO processed_events (consumer, event_id) VALUES (@c, @e) ON CONFLICT DO NOTHING", ct, ("c", consumer), ("e", ceId)) == 0)
        {
            return new OpenIncidentResult(OpenIncidentOutcome.DuplicateEvent, null);
        }

        // Signals from another producer (e.g. a manual trigger) may not have an ingest row yet.
        await ExecAsync(conn, tx, """
            INSERT INTO signals (signal_id, fingerprint, source, kind, labels, annotations, first_seen)
            VALUES (@id, @f, @source, @kind, @labels, '{}'::jsonb, @first)
            ON CONFLICT (signal_id) DO NOTHING
            """, ct,
            ("id", signal.SignalId), ("f", signal.Fingerprint), ("source", Wire(signal.Source)), ("kind", signal.Kind),
            ("labels", Jsonb(signal.Labels)), ("first", signal.FirstSeen));

        await ExecAsync(conn, tx, "SELECT pg_advisory_xact_lock(hashtext(@f))", ct, ("f", signal.Fingerprint));
        var open = await ScalarAsync<string?>(conn, tx,
            "SELECT incident_id FROM incidents WHERE fingerprint = @f AND state <> ALL(@terminal) FOR UPDATE", ct,
            ("f", signal.Fingerprint), ("terminal", Terminal.Select(Wire).ToArray()));
        if (open is not null)
        {
            await ExecAsync(conn, tx, "UPDATE incidents SET signal_count = signal_count + 1, updated_at = now() WHERE incident_id = @id", ct, ("id", open));
            await tx.CommitAsync(ct);
            return new OpenIncidentResult(OpenIncidentOutcome.AttachedToOpen, open);
        }

        var incidentId = NewIncidentId();
        var now = clock.GetUtcNow();
        await ExecAsync(conn, tx, """
            INSERT INTO incidents (incident_id, fingerprint, skill, state, signal_id, traceparent, deadline_at, created_at, updated_at)
            VALUES (@id, @f, @skill, 'Detected', @signal, @tp, @deadline, @now, @now)
            """, ct,
            ("id", incidentId), ("f", signal.Fingerprint), ("skill", Wire(skill)), ("signal", signal.SignalId),
            ("tp", (object?)traceParent ?? DBNull.Value), ("deadline", now + wallTime), ("now", now));
        await WriteTransitionAsync(conn, tx, incidentId, skill, null, IncidentState.Detected, "signal " + signal.SignalId, traceParent, ct);
        await tx.CommitAsync(ct);
        return new OpenIncidentResult(OpenIncidentOutcome.Opened, incidentId);
    }

    /// <summary>
    /// Moves an incident to <paramref name="to"/> if its current state is in <paramref name="from"/>.
    /// Re-applying a transition that already happened is a no-op (<see cref="TransitionOutcome.AlreadyInState"/>).
    /// </summary>
    public async Task<TransitionOutcome> TransitionAsync(
        string incidentId, IReadOnlySet<IncidentState> from, IncidentState to, string? reason, CancellationToken ct,
        string? diagnosisJson = null, string? escalationReason = null)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        string? current = null;
        string? skill = null;
        await using (var cmd = Cmd(conn, tx, "SELECT state, skill FROM incidents WHERE incident_id = @id FOR UPDATE", ("id", incidentId)))
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            if (await r.ReadAsync(ct))
            {
                current = r.GetString(0);
                skill = r.GetString(1);
            }
        }

        if (current is null)
        {
            throw new InvalidOperationException($"Unknown incident {incidentId}");
        }

        var currentState = Enum.Parse<IncidentState>(current);
        if (currentState == to)
        {
            return TransitionOutcome.AlreadyInState;
        }

        if (!from.Contains(currentState))
        {
            return TransitionOutcome.NotAllowed;
        }

        await ExecAsync(conn, tx, """
            UPDATE incidents SET state = @to, updated_at = now(),
                diagnosis = COALESCE(@diag, diagnosis),
                escalation_reason = COALESCE(@esc, escalation_reason)
            WHERE incident_id = @id
            """, ct,
            ("to", Wire(to)), ("id", incidentId),
            ("diag", diagnosisJson is null ? DBNull.Value : new NpgsqlParameterValue(diagnosisJson, NpgsqlDbType.Jsonb)),
            ("esc", (object?)escalationReason ?? DBNull.Value));
        await WriteTransitionAsync(conn, tx, incidentId, ParseSkill(skill!), currentState, to, reason, OrchestratorTelemetry.CurrentTraceParent(), ct);
        await tx.CommitAsync(ct);
        return TransitionOutcome.Applied;
    }

    /// <summary>Records an agent step once; returns false if (incidentId, stepId) was already recorded.</summary>
    public async Task<bool> RecordStepAsync(AgentStep step, CancellationToken ct)
    {
        var payload = contracts.Serialize(step);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var inserted = await ExecAsync(conn, tx, """
            INSERT INTO incident_steps (incident_id, step_id, agent, kind, summary, trace_id)
            VALUES (@i, @s, @a, @k, @sum, @t)
            ON CONFLICT (incident_id, step_id) DO NOTHING
            """, ct,
            ("i", step.IncidentId), ("s", step.StepId), ("a", Wire(step.Agent)), ("k", Wire(step.Kind)), ("sum", step.Summary), ("t", step.TraceId));
        if (inserted == 0)
        {
            return false;
        }

        await ExecAsync(conn, tx, "UPDATE incidents SET steps_used = steps_used + 1, updated_at = now() WHERE incident_id = @i", ct, ("i", step.IncidentId));
        await InsertOutboxAsync(conn, tx, new OutboxMessage(
            $"{step.IncidentId}:step:{step.StepId}", Topics.AgentSteps, step.IncidentId, Topics.AgentStepType, step.IncidentId, payload,
            OrchestratorTelemetry.CurrentTraceParent()), ct);
        await tx.CommitAsync(ct);
        return true;
    }

    /// <summary>Agents report cumulative token use; keep the maximum seen.</summary>
    public async Task SetLlmTokensAsync(string incidentId, int cumulativeTokens, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await ExecAsync(conn, null, "UPDATE incidents SET llm_tokens_used = GREATEST(llm_tokens_used, @n) WHERE incident_id = @i", ct, ("n", cumulativeTokens), ("i", incidentId));
    }

    public async Task<IncidentRecord?> GetIncidentAsync(string incidentId, CancellationToken ct)
    {
        var list = await QueryIncidentsAsync("WHERE i.incident_id = @id", ct, ("id", incidentId));
        return list.Count == 0 ? null : list[0];
    }

    public Task<IReadOnlyList<IncidentRecord>> ListIncidentsAsync(int limit, CancellationToken ct) =>
        QueryIncidentsAsync("ORDER BY i.created_at DESC LIMIT @limit", ct, ("limit", limit));

    public async Task<IReadOnlyList<string>> ListInFlightAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT incident_id FROM incidents WHERE state = ANY(@s) ORDER BY created_at", ("s", InFlight.Select(Wire).ToArray()));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var ids = new List<string>();
        while (await r.ReadAsync(ct))
        {
            ids.Add(r.GetString(0));
        }

        return ids;
    }

    public async Task<IReadOnlyList<StepRecord>> ListStepsAsync(string incidentId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT seq, step_id, agent, kind, summary, trace_id, created_at FROM incident_steps WHERE incident_id = @i ORDER BY seq", ("i", incidentId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var steps = new List<StepRecord>();
        while (await r.ReadAsync(ct))
        {
            steps.Add(new StepRecord(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetString(4), r.GetString(5), r.GetFieldValue<DateTimeOffset>(6)));
        }

        return steps;
    }

    public async Task<IReadOnlyList<TransitionRecord>> ListTransitionsAsync(string incidentId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT seq, from_state, to_state, reason, at FROM incident_transitions WHERE incident_id = @i ORDER BY seq", ("i", incidentId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<TransitionRecord>();
        while (await r.ReadAsync(ct))
        {
            list.Add(new TransitionRecord(r.GetInt32(0), r.IsDBNull(1) ? null : r.GetString(1), r.GetString(2), r.IsDBNull(3) ? null : r.GetString(3), r.GetFieldValue<DateTimeOffset>(4)));
        }

        return list;
    }

    // ------------------------------------------------------------------ agent tasks

    public async Task<AgentTaskRecord?> GetAgentTaskAsync(string incidentId, string stepId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT agent, context_id, task_id, state, attach_count FROM agent_tasks WHERE incident_id = @i AND step_id = @s", ("i", incidentId), ("s", stepId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct)
            ? new AgentTaskRecord(incidentId, stepId, r.GetString(0), r.GetString(1), r.IsDBNull(2) ? null : r.GetString(2), r.GetString(3), r.GetInt32(4))
            : null;
    }

    /// <summary>Creates the task row before the A2A send (state "sending"), so a crash mid-send is detectable.</summary>
    public async Task<AgentTaskRecord> EnsureAgentTaskAsync(string incidentId, string stepId, string agent, string contextId, CancellationToken ct)
    {
        await using (var conn = await db.OpenConnectionAsync(ct))
        {
            await ExecAsync(conn, null, """
                INSERT INTO agent_tasks (incident_id, step_id, agent, context_id, state)
                VALUES (@i, @s, @a, @c, 'sending')
                ON CONFLICT (incident_id, step_id) DO NOTHING
                """, ct, ("i", incidentId), ("s", stepId), ("a", agent), ("c", contextId));
        }

        return (await GetAgentTaskAsync(incidentId, stepId, ct))!;
    }

    public async Task UpdateAgentTaskAsync(string incidentId, string stepId, string? taskId, string state, bool attached, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await ExecAsync(conn, null, """
            UPDATE agent_tasks SET task_id = COALESCE(@t, task_id), state = @st, updated_at = now(),
                attach_count = attach_count + CASE WHEN @att THEN 1 ELSE 0 END
            WHERE incident_id = @i AND step_id = @s
            """, ct, ("t", (object?)taskId ?? DBNull.Value), ("st", state), ("att", attached), ("i", incidentId), ("s", stepId));
    }

    // ------------------------------------------------------------------ helpers

    public static string NewIncidentId() => "inc-" + Guid.CreateVersion7().ToString("N")[..20];

    // Generated contract enums carry their converter on properties, not on the type.
    private static readonly JsonSerializerOptions EnumJson = new() { Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() } };

    public static string Wire<TEnum>(TEnum value)
        where TEnum : struct, Enum
    {
        var json = JsonSerializer.Serialize(value, EnumJson);
        return json.Length > 1 && json[0] == '"' ? json[1..^1] : value.ToString();
    }

    public static Skill ParseSkill(string wire) => JsonSerializer.Deserialize<Skill>($"\"{wire}\"", EnumJson);

    private async Task WriteTransitionAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string incidentId, Skill skill, IncidentState? from, IncidentState to, string? reason, string? traceParent, CancellationToken ct)
    {
        var seq = await ScalarAsync<int>(conn, tx, "SELECT COALESCE(MAX(seq), 0) + 1 FROM incident_transitions WHERE incident_id = @i", ct, ("i", incidentId));
        var at = clock.GetUtcNow();
        await ExecAsync(conn, tx, "INSERT INTO incident_transitions (incident_id, seq, from_state, to_state, reason, at) VALUES (@i, @seq, @from, @to, @r, @at)", ct,
            ("i", incidentId), ("seq", seq), ("from", from is null ? DBNull.Value : Wire(from.Value)), ("to", Wire(to)), ("r", (object?)reason ?? DBNull.Value), ("at", at));
        var payload = contracts.Serialize(new IncidentStateChanged { IncidentId = incidentId, Skill = skill, State = to, At = at });
        await InsertOutboxAsync(conn, tx, new OutboxMessage(
            $"{incidentId}:state:{seq.ToString(CultureInfo.InvariantCulture)}", Topics.Incidents, incidentId, Topics.IncidentStateChangedType, incidentId, payload, traceParent), ct);
        OrchestratorTelemetry.Transitions.Add(1, new KeyValuePair<string, object?>("vigil.incident.state", Wire(to)));
    }

    internal static async Task InsertOutboxAsync(NpgsqlConnection conn, NpgsqlTransaction tx, OutboxMessage m, CancellationToken ct) =>
        await ExecAsync(conn, tx, """
            INSERT INTO outbox (event_id, topic, message_key, ce_type, ce_subject, payload, traceparent)
            VALUES (@e, @t, @k, @ty, @sub, @p, @tp)
            ON CONFLICT (event_id) DO NOTHING
            """, ct,
            ("e", m.EventId), ("t", m.Topic), ("k", m.Key), ("ty", m.CeType), ("sub", (object?)m.Subject ?? DBNull.Value), ("p", m.Payload), ("tp", (object?)m.TraceParent ?? DBNull.Value));

    private async Task<IReadOnlyList<IncidentRecord>> QueryIncidentsAsync(string tail, CancellationToken ct, params (string, object)[] ps)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, $"""
            SELECT i.incident_id, i.fingerprint, i.skill, i.state, i.signal_id, i.signal_count,
                   s.kind, s.source, s.labels::text, s.annotations::text, s.first_seen,
                   i.traceparent, i.diagnosis::text, i.escalation_reason, i.steps_used, i.llm_tokens_used,
                   i.deadline_at, i.created_at, i.updated_at
            FROM incidents i JOIN signals s ON s.signal_id = i.signal_id
            {tail}
            """, ps);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<IncidentRecord>();
        while (await r.ReadAsync(ct))
        {
            list.Add(new IncidentRecord(
                r.GetString(0), r.GetString(1), ParseSkill(r.GetString(2)), Enum.Parse<IncidentState>(r.GetString(3)), r.GetString(4), r.GetInt32(5),
                r.GetString(6), r.GetString(7), Dict(r.GetString(8)), Dict(r.GetString(9)), r.GetFieldValue<DateTimeOffset>(10),
                r.IsDBNull(11) ? null : r.GetString(11), r.IsDBNull(12) ? null : r.GetString(12), r.IsDBNull(13) ? null : r.GetString(13),
                r.GetInt32(14), r.GetInt32(15), r.GetFieldValue<DateTimeOffset>(16), r.GetFieldValue<DateTimeOffset>(17), r.GetFieldValue<DateTimeOffset>(18)));
        }

        return list;
    }

    private static Dictionary<string, string> Dict(string json) =>
        JsonSerializer.Deserialize<Dictionary<string, string>>(json) ?? [];

    private static NpgsqlParameterValue Jsonb(IReadOnlyDictionary<string, string> d) => new(JsonSerializer.Serialize(d), NpgsqlDbType.Jsonb);

    internal static NpgsqlCommand Cmd(NpgsqlConnection conn, NpgsqlTransaction? tx, string sql, params (string Name, object Value)[] ps)
    {
        var cmd = new NpgsqlCommand(sql, conn, tx);
        foreach (var (name, value) in ps)
        {
            if (value is NpgsqlParameterValue typed)
            {
                cmd.Parameters.Add(new NpgsqlParameter(name, typed.Type) { Value = typed.Value });
            }
            else
            {
                cmd.Parameters.AddWithValue(name, value);
            }
        }

        return cmd;
    }

    internal static async Task<int> ExecAsync(NpgsqlConnection conn, NpgsqlTransaction? tx, string sql, CancellationToken ct, params (string, object)[] ps)
    {
        await using var cmd = Cmd(conn, tx, sql, ps);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<T> ScalarAsync<T>(NpgsqlConnection conn, NpgsqlTransaction? tx, string sql, CancellationToken ct, params (string, object)[] ps)
    {
        await using var cmd = Cmd(conn, tx, sql, ps);
        var v = await cmd.ExecuteScalarAsync(ct);
        return v is null or DBNull ? default! : (T)v;
    }

    /// <summary>A parameter value with an explicit Postgres type (jsonb).</summary>
    private sealed record NpgsqlParameterValue(string Value, NpgsqlDbType Type);
}
