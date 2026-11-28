using System.Globalization;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Vigil.Contracts;
using Vigil.Orchestrator.Remediation;

namespace Vigil.Orchestrator.Executor;

/// <summary>
/// Lite-profile adapter: acts on Compose containers through the Docker Engine API, reached only via
/// an allow-listing socket proxy (deploy/compose: <c>docker-proxy</c>) that permits exactly
/// inspect, restart and update of the shopflow container. "Deployment" maps to a container through
/// <see cref="OrchestratorOptions.LiteTargets"/>; unmapped targets are refused.
/// Supported: restart_deployment (container restart) and patch_resources (docker update).
/// </summary>
public sealed class DockerAdapter(HttpClient http, IOptions<OrchestratorOptions> options) : IClusterAdapter
{
    public const string HttpClientName = "docker";

    // The Engine API expects PascalCase fields (Memory, NanoCpus); JsonContent defaults to camelCase.
    private static readonly System.Text.Json.JsonSerializerOptions DockerJson = new();

    public string Name => "docker";

    public bool Supports(ActionType action) => action is ActionType.RestartDeployment or ActionType.PatchResources;

    private string Api => "/v" + options.Value.DockerApiVersion;

    private string? Container(ValidatedAction a) =>
        options.Value.LiteTargets.TryGetValue($"{a.Namespace}/{a.Deployment}", out var c) ? c : null;

    public async Task<TargetState> InspectAsync(ValidatedAction action, CancellationToken ct)
    {
        var container = Container(action) ?? throw new InvalidOperationException($"no lite container mapped for {action.Namespace}/{action.Deployment}");
        using var doc = JsonDocument.Parse(await http.GetStringAsync(new Uri($"{Api}/containers/{container}/json", UriKind.Relative), ct));
        var root = doc.RootElement;
        var state = root.GetProperty("State");
        var host = root.GetProperty("HostConfig");
        return new TargetState(
            container,
            state.GetProperty("Running").GetBoolean(),
            state.GetProperty("StartedAt").GetString(),
            host.TryGetProperty("Memory", out var m) ? m.GetInt64() : 0,
            host.TryGetProperty("NanoCpus", out var c) ? c.GetInt64() : 0,
            Replicas: 1);
    }

    public Task<string?> DryRunAsync(ValidatedAction action, TargetState before, CancellationToken ct)
    {
        if (!Supports(action.Action))
        {
            return Task.FromResult<string?>($"{ActionCatalog.Wire(action.Action)} is not supported in the lite profile (Docker adapter); it runs on kind");
        }

        if (Container(action) is null)
        {
            return Task.FromResult<string?>($"{action.Namespace}/{action.Deployment} is not a lite target");
        }

        return Task.FromResult(action.Action == ActionType.PatchResources ? CheckPatch(action, before) : null);
    }

    private static string? CheckPatch(ValidatedAction action, TargetState before)
    {
        if (!string.Equals(action.Params["container"], action.Deployment, StringComparison.Ordinal))
        {
            return $"lite containers have one container named like the deployment ({action.Deployment})";
        }

        if (action.Params.TryGetValue("memoryLimit", out var mem))
        {
            var target = ActionCatalog.ParseMemoryBytes(mem)!.Value;
            if (!ActionCatalog.WithinResourceBounds(before.MemoryBytes, target))
            {
                return string.Create(CultureInfo.InvariantCulture, $"memoryLimit {mem} is outside ±50% of the current {before.MemoryBytes / (1 << 20)}Mi");
            }
        }

        if (action.Params.TryGetValue("cpuLimit", out var cpu))
        {
            var target = ActionCatalog.ParseCpuNanos(cpu)!.Value;
            if (!ActionCatalog.WithinResourceBounds(before.NanoCpus, target))
            {
                return before.NanoCpus == 0
                    ? "the container has no CPU limit, so a ±50% change is undefined"
                    : $"cpuLimit {cpu} is outside ±50% of the current limit";
            }
        }

        return null;
    }

    public async Task ApplyAsync(ValidatedAction action, TargetState before, CancellationToken ct)
    {
        switch (action.Action)
        {
            case ActionType.RestartDeployment:
                await PostAsync($"{Api}/containers/{before.Target}/restart?t=10", null, ct);
                break;
            case ActionType.PatchResources:
                var (mem, cpu) = Targets(action, before);
                await UpdateAsync(before.Target, mem, cpu, ct);
                break;
            default:
                throw new NotSupportedException(ActionCatalog.Wire(action.Action));
        }
    }

    public async Task<bool> IsAppliedAsync(ValidatedAction action, TargetState before, CancellationToken ct)
    {
        var now = await InspectAsync(action, ct);
        return action.Action switch
        {
            ActionType.RestartDeployment => !string.Equals(now.StartedAt, before.StartedAt, StringComparison.Ordinal),
            ActionType.PatchResources => Targets(action, before) == (now.MemoryBytes, now.NanoCpus),
            _ => false,
        };
    }

    public async Task<string?> RollbackAsync(ValidatedAction action, TargetState before, CancellationToken ct)
    {
        if (action.Action != ActionType.PatchResources)
        {
            return $"{ActionCatalog.Wire(action.Action)} is not reversible";
        }

        await UpdateAsync(before.Target, before.MemoryBytes, before.NanoCpus, ct);
        return null;
    }

    private static (long Memory, long NanoCpus) Targets(ValidatedAction action, TargetState before) =>
        (action.Params.TryGetValue("memoryLimit", out var m) ? ActionCatalog.ParseMemoryBytes(m)!.Value : before.MemoryBytes,
         action.Params.TryGetValue("cpuLimit", out var c) ? ActionCatalog.ParseCpuNanos(c)!.Value : before.NanoCpus);

    // Compose's mem_limit sets swap to 2× memory; keep that ratio so the update is accepted.
    private Task UpdateAsync(string container, long memory, long nanoCpus, CancellationToken ct) =>
        PostAsync($"{Api}/containers/{container}/update", new { Memory = memory, MemorySwap = memory * 2, NanoCpus = nanoCpus }, ct);

    private async Task PostAsync(string path, object? body, CancellationToken ct)
    {
        using var response = await http.PostAsync(new Uri(path, UriKind.Relative), body is null ? null : JsonContent.Create(body, options: DockerJson), ct);
        if (!response.IsSuccessStatusCode)
        {
            var text = await response.Content.ReadAsStringAsync(ct);
            throw new HttpRequestException($"docker {path} → {(int)response.StatusCode}: {text[..Math.Min(text.Length, 300)]}");
        }
    }
}
