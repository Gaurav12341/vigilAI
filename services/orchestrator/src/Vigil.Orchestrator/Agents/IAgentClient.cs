using System.Text.Json;

namespace Vigil.Orchestrator.Agents;

public enum AgentTaskState
{
    Unknown,
    Submitted,
    Working,
    InputRequired,
    AuthRequired,
    Completed,
    Failed,
    Canceled,
    Rejected,
}

/// <summary>One artifact of an agent task: a step (<c>step-*</c>) or the result (<c>diagnosis</c>).</summary>
public sealed record AgentArtifact(string ArtifactId, string? Name, JsonElement? Data, IReadOnlyDictionary<string, JsonElement> Metadata);

/// <summary>A point-in-time view of a remote agent task.</summary>
public sealed record AgentTaskSnapshot(string TaskId, string ContextId, AgentTaskState State, string? StatusText, IReadOnlyList<AgentArtifact> Artifacts)
{
    public bool IsTerminal => State is AgentTaskState.Completed or AgentTaskState.Failed or AgentTaskState.Canceled or AgentTaskState.Rejected;
}

/// <summary>
/// The orchestrator's view of a remote agent. The A2A .NET SDK is preview-only, so it stays behind
/// this interface (CLAUDE.md §3); workflows and tests never touch SDK types.
/// </summary>
public interface IAgentClient
{
    /// <summary>Sends a new task (returns as soon as the agent accepted it; work continues remotely).</summary>
    Task<AgentTaskSnapshot> StartTaskAsync(string contextId, string messageId, JsonElement input, CancellationToken ct);

    /// <summary>Finds the task created for <paramref name="contextId"/>, if any (re-attach after a crash mid-send).</summary>
    Task<AgentTaskSnapshot?> FindTaskByContextAsync(string contextId, CancellationToken ct);

    Task<AgentTaskSnapshot> GetTaskAsync(string taskId, CancellationToken ct);

    Task CancelTaskAsync(string taskId, CancellationToken ct);
}

/// <summary>The agent rejected or failed a call (protocol-level error).</summary>
public class AgentCallException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>The agent does not know the task (e.g. it restarted with an in-memory task store).</summary>
public sealed class AgentTaskNotFoundException(string taskId, Exception? inner = null)
    : AgentCallException($"agent task {taskId} not found", inner)
{
    public string TaskId { get; } = taskId;
}

/// <summary>Resolves the client for a named agent ("rca-agent", later "dlq-agent", "perf-agent").</summary>
public interface IAgentDirectory
{
    IAgentClient Resolve(string agent);
}
