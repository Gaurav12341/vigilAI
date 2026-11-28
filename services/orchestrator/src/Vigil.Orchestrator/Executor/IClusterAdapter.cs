using Vigil.Contracts;
using Vigil.Orchestrator.Remediation;

namespace Vigil.Orchestrator.Executor;

/// <summary>
/// Live state of an action's target, read before the change. It is persisted with the run, so it
/// is both the rollback target and the reference for "was the change already applied?" after a crash.
/// </summary>
public sealed record TargetState(string Target, bool Running, string? StartedAt, long MemoryBytes, long NanoCpus, int? Replicas);

/// <summary>
/// How the deterministic executor touches the platform. One implementation per profile:
/// <see cref="DockerAdapter"/> for lite (Compose), a Kubernetes adapter for the kind profile (Phase 8).
/// Adapters do exactly what they are told; all decisions (allow-list, bounds, approval) are made before.
/// </summary>
public interface IClusterAdapter
{
    string Name { get; }

    bool Supports(ActionType action);

    Task<TargetState> InspectAsync(ValidatedAction action, CancellationToken ct);

    /// <summary>Checks the change against the live state without applying it. Returns an error, or null if it would apply.</summary>
    Task<string?> DryRunAsync(ValidatedAction action, TargetState before, CancellationToken ct);

    Task ApplyAsync(ValidatedAction action, TargetState before, CancellationToken ct);

    /// <summary>After a crash in the middle of applying: did the change land?</summary>
    Task<bool> IsAppliedAsync(ValidatedAction action, TargetState before, CancellationToken ct);

    /// <summary>Restores <paramref name="before"/>. Returns an error, or null when rolled back.</summary>
    Task<string?> RollbackAsync(ValidatedAction action, TargetState before, CancellationToken ct);
}

/// <summary>Adapter for profiles without a write path: every action fails its dry run.</summary>
public sealed class NoClusterAdapter : IClusterAdapter
{
    public string Name => "none";

    public bool Supports(ActionType action) => false;

    public Task<TargetState> InspectAsync(ValidatedAction action, CancellationToken ct) =>
        Task.FromResult(new TargetState($"{action.Namespace}/{action.Deployment}", false, null, 0, 0, null));

    public Task<string?> DryRunAsync(ValidatedAction action, TargetState before, CancellationToken ct) => Task.FromResult<string?>("no cluster adapter configured");

    public Task ApplyAsync(ValidatedAction action, TargetState before, CancellationToken ct) => throw new NotSupportedException("no cluster adapter configured");

    public Task<bool> IsAppliedAsync(ValidatedAction action, TargetState before, CancellationToken ct) => Task.FromResult(false);

    public Task<string?> RollbackAsync(ValidatedAction action, TargetState before, CancellationToken ct) => Task.FromResult<string?>("no cluster adapter configured");
}
