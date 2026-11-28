using System.Text.Json;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Npgsql;

namespace Vigil.Orchestrator.Persistence;

/// <summary>
/// Microsoft Agent Framework checkpoint store backed by the <c>workflow_checkpoints</c> table.
/// One workflow session per incident (session id = incident id). The framework commits a
/// checkpoint at the end of every superstep; after a restart the orchestrator resumes each
/// in-flight incident from its latest checkpoint (CLAUDE.md §6).
/// </summary>
public sealed class PostgresCheckpointStore(NpgsqlDataSource db) : JsonCheckpointStore
{
    public override async ValueTask<CheckpointInfo> CreateCheckpointAsync(string sessionId, JsonElement value, CheckpointInfo? parent = null)
    {
        var info = new CheckpointInfo(sessionId, Guid.CreateVersion7().ToString("N"));
        await using var cmd = db.CreateCommand(
            "INSERT INTO workflow_checkpoints (session_id, checkpoint_id, parent_checkpoint_id, data) VALUES (@s, @c, @p, @d)");
        cmd.Parameters.AddWithValue("s", sessionId);
        cmd.Parameters.AddWithValue("c", info.CheckpointId);
        cmd.Parameters.AddWithValue("p", (object?)parent?.CheckpointId ?? DBNull.Value);
        cmd.Parameters.AddWithValue("d", value.GetRawText()); // verbatim: key order matters ($type first)
        await cmd.ExecuteNonQueryAsync();
        return info;
    }

    public override async ValueTask<JsonElement> RetrieveCheckpointAsync(string sessionId, CheckpointInfo key)
    {
        await using var cmd = db.CreateCommand("SELECT data FROM workflow_checkpoints WHERE session_id = @s AND checkpoint_id = @c");
        cmd.Parameters.AddWithValue("s", sessionId);
        cmd.Parameters.AddWithValue("c", key.CheckpointId);
        var json = await cmd.ExecuteScalarAsync() as string
            ?? throw new KeyNotFoundException($"Checkpoint {key.CheckpointId} not found for session {sessionId}");
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.Clone();
    }

    /// <summary>Checkpoints of a session in commit order; with <paramref name="withParent"/>, only its children.</summary>
    public override async ValueTask<IEnumerable<CheckpointInfo>> RetrieveIndexAsync(string sessionId, CheckpointInfo? withParent = null)
    {
        await using var cmd = db.CreateCommand(withParent is null
            ? "SELECT checkpoint_id FROM workflow_checkpoints WHERE session_id = @s ORDER BY seq"
            : "SELECT checkpoint_id FROM workflow_checkpoints WHERE session_id = @s AND parent_checkpoint_id = @p ORDER BY seq");
        cmd.Parameters.AddWithValue("s", sessionId);
        if (withParent is not null)
        {
            cmd.Parameters.AddWithValue("p", withParent.CheckpointId);
        }

        var list = new List<CheckpointInfo>();
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
        {
            list.Add(new CheckpointInfo(sessionId, r.GetString(0)));
        }

        return list;
    }

    /// <summary>The most recent checkpoint of a session, or null if it never checkpointed.</summary>
    public async Task<CheckpointInfo?> LatestAsync(string sessionId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("SELECT checkpoint_id FROM workflow_checkpoints WHERE session_id = @s ORDER BY seq DESC LIMIT 1");
        cmd.Parameters.AddWithValue("s", sessionId);
        return await cmd.ExecuteScalarAsync(ct) is string id ? new CheckpointInfo(sessionId, id) : null;
    }
}
