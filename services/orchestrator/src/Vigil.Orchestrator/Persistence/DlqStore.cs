using System.Text.Json;
using Npgsql;
using Vigil.Contracts;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Dlq;
using static Vigil.Orchestrator.Persistence.IncidentStore;

namespace Vigil.Orchestrator.Persistence;

/// <summary>One replay ledger row (see migration 003).</summary>
public sealed record LedgerRow(
    string DlqTopic, int Partition, long Offset, string ReplayId, string? FixId, string Disposition, string Status,
    string? Key, IReadOnlyDictionary<string, string> Headers, string? Payload, string? Error, string? TargetWatermarksJson);

public static class LedgerStatus
{
    public const string Planned = "planned";
    public const string Producing = "producing";
    public const string Produced = "produced";
    public const string Quarantined = "quarantined";
    public const string Left = "left";
}

/// <summary>
/// Postgres state of the DLQ skill: the watcher's claims, the agent's fixes and the replay ledger.
/// The ledger's primary key is the DLQ coordinate, so no message is ever replayed twice, whatever
/// incident, proposal or restart it comes from.
/// </summary>
public sealed class DlqStore(NpgsqlDataSource db, ContractValidator contracts)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    // ------------------------------------------------------------------ watcher

    public async Task<Dictionary<int, long>> ClaimedThroughAsync(string topic, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT partition, claimed_through FROM dlq_watch WHERE topic = @t", ("t", topic));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var d = new Dictionary<int, long>();
        while (await r.ReadAsync(ct))
        {
            d[r.GetInt32(0)] = r.GetInt64(1);
        }

        return d;
    }

    /// <summary>Starts watching a partition at <paramref name="start"/> (no-op if it is already watched).</summary>
    public async Task InitWatchAsync(string topic, int partition, long start, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await ExecAsync(conn, null, "INSERT INTO dlq_watch (topic, partition, claimed_through) VALUES (@t, @p, @s) ON CONFLICT DO NOTHING", ct,
            ("t", topic), ("p", partition), ("s", start));
    }

    public async Task<bool> HasOpenIncidentAsync(string fingerprint, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        return await ScalarAsync<bool>(conn, null, "SELECT EXISTS (SELECT 1 FROM incidents WHERE fingerprint = @f AND NOT (state = ANY(@terminal)))", ct,
            ("f", fingerprint), ("terminal", Terminal.Select(Wire).ToArray()));
    }

    /// <summary>
    /// Runs inside the signal's transaction: records the claimed ranges and advances the watch
    /// marks, but only from where they still are (a concurrent claim makes this fail and roll back).
    /// </summary>
    public static async Task ClaimInTransactionAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string signalId, string topic, IReadOnlyList<OffsetRange> ranges, CancellationToken ct)
    {
        foreach (var r in ranges)
        {
            var moved = await ExecAsync(conn, tx, "UPDATE dlq_watch SET claimed_through = @to, updated_at = now() WHERE topic = @t AND partition = @p AND claimed_through = @from", ct,
                ("t", topic), ("p", r.Partition), ("from", r.From), ("to", r.To));
            if (moved != 1)
            {
                throw new InvalidOperationException($"DLQ claim of {topic} {r} lost a race; retrying next tick");
            }

            await ExecAsync(conn, tx, "INSERT INTO dlq_claims (signal_id, topic, partition, from_offset, to_offset) VALUES (@s, @t, @p, @from, @to)", ct,
                ("s", signalId), ("t", topic), ("p", r.Partition), ("from", r.From), ("to", r.To));
        }
    }

    public async Task<IReadOnlyList<OffsetRange>> ClaimsAsync(string signalId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT partition, from_offset, to_offset FROM dlq_claims WHERE signal_id = @s ORDER BY partition", ("s", signalId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<OffsetRange>();
        while (await r.ReadAsync(ct))
        {
            list.Add(new OffsetRange(r.GetInt32(0), r.GetInt64(1), r.GetInt64(2)));
        }

        return list;
    }

    // ------------------------------------------------------------------ fixes

    public async Task SaveFixesAsync(string incidentId, IReadOnlyList<DlqFix> fixes, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        foreach (var fix in fixes)
        {
            await ExecAsync(conn, tx, "INSERT INTO dlq_fixes (incident_id, fix_id, payload) VALUES (@i, @f, @p) ON CONFLICT DO NOTHING", ct,
                ("i", incidentId), ("f", fix.FixId), ("p", contracts.Serialize(fix)));
        }

        await tx.CommitAsync(ct);
    }

    /// <summary>The incident's fixes, re-validated against the DlqFix contract.</summary>
    public async Task<IReadOnlyList<DlqFix>> FixesAsync(string incidentId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT payload FROM dlq_fixes WHERE incident_id = @i ORDER BY created_at, fix_id", ("i", incidentId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<DlqFix>();
        while (await r.ReadAsync(ct))
        {
            list.Add(contracts.Parse<DlqFix>(r.GetString(0)));
        }

        return list;
    }

    // ------------------------------------------------------------------ replay ledger

    /// <summary>
    /// Records the plan. A coordinate already owned by another proposal is taken over only while
    /// nothing has happened to it there (planned/left); produced, producing or quarantined rows
    /// are never touched again. Returns how many rows this proposal now owns.
    /// </summary>
    public async Task<int> PlanAsync(string incidentId, string proposalId, string targetTopic, IReadOnlyList<LedgerRow> rows, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        foreach (var row in rows)
        {
            await ExecAsync(conn, tx, """
                INSERT INTO replay_ledger (dlq_topic, partition, "offset", replay_id, incident_id, proposal_id, fix_id, disposition, status,
                                           message_key, headers, payload, error, target_topic)
                VALUES (@t, @p, @o, @rid, @i, @prop, @fix, @disp, 'planned', @key, @h::jsonb, @payload, @err, @target)
                ON CONFLICT (dlq_topic, partition, "offset") DO UPDATE SET
                    incident_id = EXCLUDED.incident_id, proposal_id = EXCLUDED.proposal_id, fix_id = EXCLUDED.fix_id,
                    disposition = EXCLUDED.disposition, status = 'planned', headers = EXCLUDED.headers, payload = EXCLUDED.payload,
                    error = EXCLUDED.error, target_topic = EXCLUDED.target_topic, updated_at = now()
                WHERE replay_ledger.status IN ('planned', 'left')
                """, ct,
                ("t", row.DlqTopic), ("p", row.Partition), ("o", row.Offset), ("rid", row.ReplayId), ("i", incidentId), ("prop", proposalId),
                ("fix", (object?)row.FixId ?? DBNull.Value), ("disp", row.Disposition), ("key", (object?)row.Key ?? DBNull.Value),
                ("h", JsonSerializer.Serialize(row.Headers)), ("payload", (object?)row.Payload ?? DBNull.Value), ("err", (object?)row.Error ?? DBNull.Value),
                ("target", targetTopic));
        }

        var owned = await ScalarAsync<long>(conn, tx, "SELECT count(*) FROM replay_ledger WHERE proposal_id = @p", ct, ("p", proposalId));
        await tx.CommitAsync(ct);
        return (int)owned;
    }

    public async Task<IReadOnlyList<LedgerRow>> RowsAsync(string proposalId, string status, int limit, CancellationToken ct, string? disposition = null)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, """
            SELECT dlq_topic, partition, "offset", replay_id, fix_id, disposition, status, message_key, headers::text, payload, error, target_watermarks::text
            FROM replay_ledger WHERE proposal_id = @p AND status = @s AND (@d::text IS NULL OR disposition = @d)
            ORDER BY partition, "offset" LIMIT @n
            """, ("p", proposalId), ("s", status), ("d", (object?)disposition ?? DBNull.Value), ("n", limit));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<LedgerRow>();
        while (await r.ReadAsync(ct))
        {
            list.Add(new LedgerRow(r.GetString(0), r.GetInt32(1), r.GetInt64(2), r.GetString(3), r.IsDBNull(4) ? null : r.GetString(4), r.GetString(5), r.GetString(6),
                r.IsDBNull(7) ? null : r.GetString(7), JsonSerializer.Deserialize<Dictionary<string, string>>(r.GetString(8)) ?? [],
                r.IsDBNull(9) ? null : r.GetString(9), r.IsDBNull(10) ? null : r.GetString(10), r.IsDBNull(11) ? null : r.GetString(11)));
        }

        return list;
    }

    /// <summary>Before handing a batch to Kafka: mark it producing, with the target's end offsets as of now.</summary>
    public async Task MarkProducingAsync(string proposalId, IReadOnlyList<string> replayIds, IReadOnlyDictionary<int, long> watermarks, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await ExecAsync(conn, null, """
            UPDATE replay_ledger SET status = 'producing', target_watermarks = @w::jsonb, updated_at = now()
            WHERE proposal_id = @p AND replay_id = ANY(@ids) AND status = 'planned'
            """, ct, ("p", proposalId), ("ids", replayIds.ToArray()), ("w", JsonSerializer.Serialize(watermarks.ToDictionary(kv => kv.Key.ToString(System.Globalization.CultureInfo.InvariantCulture), kv => kv.Value))));
    }

    public async Task MarkProducedAsync(IReadOnlyList<Delivered> delivered, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        foreach (var d in delivered)
        {
            await ExecAsync(conn, tx, """
                UPDATE replay_ledger SET status = 'produced', target_partition = @tp, target_offset = @to, updated_at = now()
                WHERE replay_id = @rid AND status = 'producing'
                """, ct, ("rid", d.ReplayId), ("tp", d.Partition), ("to", d.Offset));
        }

        await tx.CommitAsync(ct);
    }

    /// <summary>A 'producing' row that is not in the target topic was never delivered: it may be sent (once) again.</summary>
    public async Task MarkPlannedAgainAsync(IReadOnlyList<string> replayIds, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await ExecAsync(conn, null, "UPDATE replay_ledger SET status = 'planned', target_watermarks = NULL, updated_at = now() WHERE replay_id = ANY(@ids) AND status = 'producing'", ct,
            ("ids", replayIds.ToArray()));
    }

    /// <summary>After the replays: quarantine the quarantine cluster, leave the rest for a human.</summary>
    public async Task SettleNonReplaysAsync(string proposalId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await ExecAsync(conn, null, """
            UPDATE replay_ledger SET status = CASE WHEN disposition = 'quarantine' THEN 'quarantined' ELSE 'left' END, updated_at = now()
            WHERE proposal_id = @p AND status = 'planned' AND disposition <> 'replay'
            """, ct, ("p", proposalId));
    }

    /// <summary>(disposition, status) → count, for the proposal's rows.</summary>
    public async Task<IReadOnlyDictionary<(string Disposition, string Status), int>> SummaryAsync(string proposalId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var cmd = Cmd(conn, null, "SELECT disposition, status, count(*) FROM replay_ledger WHERE proposal_id = @p GROUP BY 1, 2", ("p", proposalId));
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var d = new Dictionary<(string, string), int>();
        while (await r.ReadAsync(ct))
        {
            d[(r.GetString(0), r.GetString(1))] = (int)r.GetInt64(2);
        }

        return d;
    }

    /// <summary>Messages in the claimed ranges that another proposal already replayed or quarantined.</summary>
    public async Task<int> HandledElsewhereAsync(string dlqTopic, IReadOnlyList<OffsetRange> ranges, string proposalId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        var total = 0L;
        foreach (var r in ranges)
        {
            total += await ScalarAsync<long>(conn, null, """
                SELECT count(*) FROM replay_ledger WHERE dlq_topic = @t AND partition = @p AND "offset" >= @from AND "offset" < @to
                  AND proposal_id <> @prop AND status IN ('producing', 'produced', 'quarantined')
                """, ct, ("t", dlqTopic), ("p", r.Partition), ("from", r.From), ("to", r.To), ("prop", proposalId));
        }

        return (int)total;
    }

    internal static Dictionary<int, long> ParseWatermarks(string json) =>
        (JsonSerializer.Deserialize<Dictionary<string, long>>(json, Json) ?? []).ToDictionary(kv => int.Parse(kv.Key, System.Globalization.CultureInfo.InvariantCulture), kv => kv.Value);
}
