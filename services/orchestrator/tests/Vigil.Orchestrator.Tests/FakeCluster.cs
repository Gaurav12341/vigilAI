using System.Collections.Concurrent;
using Vigil.Contracts;
using Vigil.Orchestrator.Executor;
using Vigil.Orchestrator.Remediation;

namespace Vigil.Orchestrator.Tests;

/// <summary>
/// In-memory cluster for executor tests: one "container" per deployment name (deployments are unique
/// per test). Records every apply and rollback so tests can prove nothing runs twice.
/// </summary>
public sealed class FakeCluster : IClusterAdapter
{
    private readonly ConcurrentDictionary<string, TargetState> _targets = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, int> Applies { get; } = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, int> Rollbacks { get; } = new(StringComparer.Ordinal);

    /// <summary>Deployments whose apply blocks until the test releases it (to "kill" mid-apply/verify).</summary>
    public ConcurrentDictionary<string, TaskCompletionSource> HoldApply { get; } = new(StringComparer.Ordinal);

    public string Name => "fake";

    public bool Supports(ActionType action) => action is ActionType.RestartDeployment or ActionType.PatchResources;

    public TargetState Current(string deployment) => _targets[deployment];

    public Task<TargetState> InspectAsync(ValidatedAction action, CancellationToken ct) =>
        Task.FromResult(_targets.GetOrAdd(action.Deployment, d => new TargetState(d, true, "t0", 384L << 20, 0, 1)));

    public Task<string?> DryRunAsync(ValidatedAction action, TargetState before, CancellationToken ct)
    {
        if (action.Params.TryGetValue("memoryLimit", out var mem) && !ActionCatalog.WithinResourceBounds(before.MemoryBytes, ActionCatalog.ParseMemoryBytes(mem)!.Value))
        {
            return Task.FromResult<string?>("memoryLimit outside ±50%");
        }

        return Task.FromResult<string?>(null);
    }

    public async Task ApplyAsync(ValidatedAction action, TargetState before, CancellationToken ct)
    {
        Applies.AddOrUpdate(action.Deployment, 1, (_, n) => n + 1);
        _targets[action.Deployment] = action.Action == ActionType.RestartDeployment
            ? before with { StartedAt = "t" + Applies[action.Deployment] }
            : before with { MemoryBytes = ActionCatalog.ParseMemoryBytes(action.Params["memoryLimit"])!.Value };
        if (HoldApply.TryGetValue(action.Deployment, out var hold))
        {
            await hold.Task.WaitAsync(ct);
        }
    }

    public Task<bool> IsAppliedAsync(ValidatedAction action, TargetState before, CancellationToken ct) =>
        Task.FromResult(_targets[action.Deployment] != before);

    public Task<string?> RollbackAsync(ValidatedAction action, TargetState before, CancellationToken ct)
    {
        if (action.Action != ActionType.PatchResources)
        {
            return Task.FromResult<string?>("not reversible");
        }

        Rollbacks.AddOrUpdate(action.Deployment, 1, (_, n) => n + 1);
        _targets[action.Deployment] = before;
        return Task.FromResult<string?>(null);
    }
}

/// <summary>Prometheus stand-in: the verification query returns whatever the test set (default: healthy, 0).</summary>
public sealed class FakeMetrics : IMetricQuery
{
    public double? Value { get; set; } = 0;

    public ConcurrentQueue<string> Queries { get; } = new();

    public Task<double?> QueryAsync(string promql, CancellationToken ct)
    {
        Queries.Enqueue(promql);
        return Task.FromResult(Value);
    }
}
