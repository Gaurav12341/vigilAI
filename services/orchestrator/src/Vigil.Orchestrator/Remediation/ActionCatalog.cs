using System.Globalization;
using System.Text.RegularExpressions;
using Vigil.Contracts;

namespace Vigil.Orchestrator.Remediation;

/// <summary>Static facts about one allow-listed action (CLAUDE.md §7.1).</summary>
public sealed record ActionSpec(
    ActionType Action,
    Risk Risk,
    IReadOnlySet<string> Required,
    IReadOnlySet<string> Optional,
    bool Reversible,
    string RollbackPlan);

/// <summary>A proposed action after validation: the target plus normalized parameters.</summary>
public sealed record ValidatedAction(ActionType Action, string Namespace, string Deployment, IReadOnlyDictionary<string, string> Params, ActionSpec Spec);

/// <summary>
/// The executor allow-list as data: which actions exist, which parameters each takes, their bounds,
/// risk, rollback plan, and the verification check per diagnosis category. Everything here is
/// deterministic and owned by the orchestrator; the LLM only picks an action and its parameters,
/// and those are validated against this table at proposal time and again before execution.
/// </summary>
public static partial class ActionCatalog
{
    /// <summary>The only namespace the executor may touch (CLAUDE.md §7.5).</summary>
    public const string AllowedNamespace = "shopflow";

    public const int MinReplicas = 1;
    public const int MaxReplicas = 5;

    /// <summary>patch_resources may move a limit by at most this factor either way (±50%).</summary>
    public const double MaxResourceChange = 0.5;

    /// <summary>apply_config keys the executor accepts, with their inclusive integer bounds.</summary>
    public static readonly IReadOnlyDictionary<string, (int Min, int Max)> ConfigKeys = new Dictionary<string, (int, int)>(StringComparer.Ordinal)
    {
        ["DB_POOL_SIZE"] = (2, 100),
        ["HTTP_HANDLER_LIFETIME_SECONDS"] = (30, 3600),
        ["CACHE_TTL_SECONDS"] = (0, 3600),
        ["BATCH_SIZE"] = (1, 1000),
    };

    private static readonly IReadOnlySet<string> Target = new HashSet<string>(StringComparer.Ordinal) { "namespace", "deployment" };

    private static HashSet<string> With(params string[] extra) => [.. Target, .. extra];

    public static readonly IReadOnlyDictionary<ActionType, ActionSpec> Specs = new Dictionary<ActionType, ActionSpec>
    {
        [ActionType.RestartDeployment] = new(ActionType.RestartDeployment, Risk.Low, Target, new HashSet<string>(), Reversible: false,
            "A restart is not reversible. If verification fails, the incident is marked Failed for a human to take over; nothing else changes."),
        [ActionType.ScaleDeployment] = new(ActionType.ScaleDeployment, Risk.Low, With("replicas"), new HashSet<string>(), Reversible: true,
            "Scale back to the replica count recorded before the change."),
        [ActionType.PatchResources] = new(ActionType.PatchResources, Risk.Medium, With("container"), new HashSet<string>(StringComparer.Ordinal) { "memoryLimit", "cpuLimit" }, Reversible: true,
            "Restore the memory/CPU limits recorded before the change."),
        [ActionType.RollbackDeployment] = new(ActionType.RollbackDeployment, Risk.Medium, Target, new HashSet<string>(), Reversible: true,
            "Roll forward to the revision that was live before the rollback."),
        [ActionType.ApplyConfig] = new(ActionType.ApplyConfig, Risk.Medium, With("key", "value"), new HashSet<string>(), Reversible: true,
            "Restore the previous value of the key."),
        [ActionType.PauseConsumer] = new(ActionType.PauseConsumer, Risk.Medium, With("consumerGroup"), new HashSet<string>(), Reversible: true,
            "Resume the consumer group."),
        [ActionType.ReplayDlq] = new(ActionType.ReplayDlq, Risk.Medium, new HashSet<string>(StringComparer.Ordinal) { "namespace", "topic", "maxMessages", "ranges" }, new HashSet<string>(), Reversible: false,
            "A replay cannot be taken back. It is idempotent through the replay ledger (each dead-lettered message is replayed at most once, ever), only schema-valid messages are sent, and messages that fail again land back in the DLQ for a human."),
    };

    /// <summary>
    /// Validates an action proposed by an agent. Returns null and an error when the action is not
    /// allow-listed, targets another namespace, has missing/unknown parameters or is out of bounds.
    /// Bounds that need the live value (patch_resources ±50%) are checked by the executor's dry run.
    /// </summary>
    public static ValidatedAction? Validate(ActionType action, IReadOnlyDictionary<string, string> rawParams, out string? error)
    {
        error = null;
        if (!Specs.TryGetValue(action, out var spec))
        {
            error = $"action {action} is not allow-listed";
            return null;
        }

        var p = rawParams.ToDictionary(kv => kv.Key, kv => kv.Value.Trim(), StringComparer.Ordinal);
        var unknown = p.Keys.Where(k => !spec.Required.Contains(k) && !spec.Optional.Contains(k)).ToList();
        if (unknown.Count > 0)
        {
            error = $"unknown parameter(s) for {Wire(action)}: {string.Join(", ", unknown)}";
            return null;
        }

        var missing = spec.Required.Where(k => !p.TryGetValue(k, out var v) || v.Length == 0).ToList();
        if (missing.Count > 0)
        {
            error = $"missing parameter(s) for {Wire(action)}: {string.Join(", ", missing)}";
            return null;
        }

        if (!string.Equals(p["namespace"], AllowedNamespace, StringComparison.Ordinal))
        {
            error = $"namespace '{p["namespace"]}' is outside the executor's scope ({AllowedNamespace})";
            return null;
        }

        if (action == ActionType.ReplayDlq)
        {
            error = CheckReplay(p);
            return error is null ? new ValidatedAction(action, p["namespace"], p["topic"], p, spec) : null;
        }

        if (!NameRegex().IsMatch(p["deployment"]))
        {
            error = $"invalid deployment name '{p["deployment"]}'";
            return null;
        }

        error = action switch
        {
            ActionType.ScaleDeployment => CheckReplicas(p["replicas"]),
            ActionType.PatchResources => CheckResources(p),
            ActionType.ApplyConfig => CheckConfig(p["key"], p["value"]),
            ActionType.PauseConsumer => NameRegex().IsMatch(p["consumerGroup"]) ? null : "invalid consumerGroup",
            _ => null,
        };
        return error is null ? new ValidatedAction(action, p["namespace"], p["deployment"], p, spec) : null;
    }

    /// <summary>Hard cap on one replay_dlq (the executor also applies the configured, smaller bound).</summary>
    public const int MaxReplayMessages = 10_000;

    private static string? CheckReplay(Dictionary<string, string> p)
    {
        if (!TopicRegex().IsMatch(p["topic"]))
        {
            return $"invalid topic '{p["topic"]}'";
        }

        if (!int.TryParse(p["maxMessages"], NumberStyles.None, CultureInfo.InvariantCulture, out var max) || max is < 1 or > MaxReplayMessages)
        {
            return $"maxMessages must be an integer in [1, {MaxReplayMessages}]";
        }

        var ranges = ParseRanges(p["ranges"]);
        if (ranges is null)
        {
            return "ranges must look like 0:120-340[,1:5-9]";
        }

        return ranges.Sum(r => r.Count) > max ? "ranges cover more than maxMessages" : null;
    }

    /// <summary>"0:120-340,1:5-9" → offset ranges [from, to) per partition; null if malformed.</summary>
    public static IReadOnlyList<Dlq.OffsetRange>? ParseRanges(string text)
    {
        var list = new List<Dlq.OffsetRange>();
        foreach (var part in text.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var m = RangeRegex().Match(part);
            if (!m.Success
                || !int.TryParse(m.Groups[1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var partition)
                || !long.TryParse(m.Groups[2].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var from)
                || !long.TryParse(m.Groups[3].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var to)
                || to <= from || list.Any(r => r.Partition == partition))
            {
                return null;
            }

            list.Add(new Dlq.OffsetRange(partition, from, to));
        }

        return list.Count == 0 ? null : list;
    }

    private static string? CheckReplicas(string value) =>
        int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var n) && n is >= MinReplicas and <= MaxReplicas
            ? null
            : $"replicas must be an integer in [{MinReplicas}, {MaxReplicas}]";

    private static string? CheckResources(Dictionary<string, string> p)
    {
        if (!NameRegex().IsMatch(p["container"]))
        {
            return "invalid container name";
        }

        var hasMem = p.TryGetValue("memoryLimit", out var mem);
        var hasCpu = p.TryGetValue("cpuLimit", out var cpu);
        if (!hasMem && !hasCpu)
        {
            return "patch_resources needs memoryLimit and/or cpuLimit";
        }

        if (hasMem && ParseMemoryBytes(mem!) is null)
        {
            return $"invalid memoryLimit '{mem}' (use e.g. 512Mi)";
        }

        return hasCpu && ParseCpuNanos(cpu!) is null ? $"invalid cpuLimit '{cpu}' (use e.g. 500m or 1)" : null;
    }

    private static string? CheckConfig(string key, string value)
    {
        if (!ConfigKeys.TryGetValue(key, out var bounds))
        {
            return $"config key '{key}' is not allow-listed";
        }

        return int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var n) && n >= bounds.Min && n <= bounds.Max
            ? null
            : $"{key} must be an integer in [{bounds.Min}, {bounds.Max}]";
    }

    /// <summary>True if <paramref name="target"/> is within ±50% of <paramref name="current"/>.</summary>
    public static bool WithinResourceBounds(long current, long target) =>
        current > 0 && target >= current * (1 - MaxResourceChange) && target <= current * (1 + MaxResourceChange);

    /// <summary>Kubernetes memory quantity (Ki/Mi/Gi or plain bytes) → bytes.</summary>
    public static long? ParseMemoryBytes(string quantity)
    {
        var m = MemoryRegex().Match(quantity);
        if (!m.Success || !long.TryParse(m.Groups[1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var n))
        {
            return null;
        }

        long factor = m.Groups[2].Value switch
        {
            "" => 1,
            "Ki" => 1L << 10,
            "Mi" => 1L << 20,
            "Gi" => 1L << 30,
            _ => 0,
        };
        return factor == 0 || n <= 0 || n > (64L << 30) / factor ? null : n * factor;
    }

    /// <summary>Kubernetes CPU quantity ("500m" or "1.5") → nano-CPUs (Docker's unit).</summary>
    public static long? ParseCpuNanos(string quantity)
    {
        if (quantity.EndsWith('m') && long.TryParse(quantity[..^1], NumberStyles.None, CultureInfo.InvariantCulture, out var milli))
        {
            return milli is > 0 and <= 64_000 ? milli * 1_000_000 : null;
        }

        return double.TryParse(quantity, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var cores) && cores is > 0 and <= 64
            ? (long)Math.Round(cores * 1_000_000_000)
            : null;
    }

    // ------------------------------------------------------------------ verification

    private const string Job = "job=\"shopflow/shopflow\"";

    /// <summary>
    /// The metric check that decides success or rollback, per diagnosis category. Thresholds mirror
    /// the alert rules (deploy/alertmanager/rules/shopflow.rules.yml): the fix worked when the
    /// symptom that fired the alert stays below its alert threshold for the whole window.
    /// <c>{window}</c> is replaced by the window in seconds when the check runs.
    /// </summary>
    public static VerificationCheck VerificationFor(RcaCategory category)
    {
        const int window = 120;
        return category switch
        {
            RcaCategory.Oom => new VerificationCheck
            {
                Description = "shopflow working set stays below 250 MiB (the ShopflowMemoryHigh threshold) for 2 minutes after the action",
                Promql = $"max(max_over_time(dotnet_process_memory_working_set_bytes{{{Job}}}[{{window}}s]))",
                Comparator = VerificationCheckComparator.Lt,
                Threshold = 250d * 1024 * 1024,
                WindowSeconds = window,
            },
            RcaCategory.ConsumerLagSlowDownstream or RcaCategory.ConsumerLagPoisonMessage => new VerificationCheck
            {
                Description = "shopflow consumer lag stays below 100 messages (the ShopflowConsumerLagHigh threshold) for 2 minutes",
                Promql = $"max(max_over_time(shopflow_consumer_lag{{{Job}}}[{{window}}s]))",
                Comparator = VerificationCheckComparator.Lt,
                Threshold = 100,
                WindowSeconds = window,
            },
            RcaCategory.LatencyDbSlowQuery or RcaCategory.LatencyCpuThrottling => new VerificationCheck
            {
                Description = "shopflow p99 latency over the 2 minutes after the action is below 500 ms (the ShopflowHighLatency threshold)",
                Promql = $"histogram_quantile(0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket{{{Job}}}[{{window}}s])))",
                Comparator = VerificationCheckComparator.Lt,
                Threshold = 0.5,
                WindowSeconds = window,
            },
            _ => new VerificationCheck
            {
                // A shopflow that reports no metrics at all counts as failing (absent → +1000).
                Description = "shopflow is reporting and its 5xx rate over the 2 minutes after the action is below 0.1 req/s",
                Promql = $"(sum(rate(http_server_request_duration_seconds_count{{{Job}, http_response_status_code=~\"5..\"}}[{{window}}s])) or vector(0)) + (absent(dotnet_process_memory_working_set_bytes{{{Job}}}) * 1000 or vector(0))",
                Comparator = VerificationCheckComparator.Lt,
                Threshold = 0.1,
                WindowSeconds = window,
            },
        };
    }

    /// <summary>
    /// replay_dlq succeeded when none of this incident's replayed messages was dead-lettered again
    /// within the window (shopflow labels re-dead-lettered replays with the incident that replayed
    /// them) and shopflow is reporting at all. Every replay must also be recorded as delivered
    /// in the ledger; the executor checks that itself.
    /// </summary>
    public static VerificationCheck ReplayVerification(string incidentId) => new()
    {
        Description = "no replayed message is dead-lettered again within 2 minutes of the replay",
        Promql = $"(sum(max_over_time(shopflow_messages_dead_lettered_total{{{Job}, replay_incident=\"{incidentId}\"}}[{{window}}s])) or vector(0)) + (absent(dotnet_process_memory_working_set_bytes{{{Job}}}) * 1000 or vector(0))",
        Comparator = VerificationCheckComparator.Lt,
        Threshold = 1,
        WindowSeconds = 120,
    };

    public static bool Compare(double observed, VerificationCheckComparator comparator, double threshold) => comparator switch
    {
        VerificationCheckComparator.Lt => observed < threshold,
        VerificationCheckComparator.Lte => observed <= threshold,
        VerificationCheckComparator.Gt => observed > threshold,
        VerificationCheckComparator.Gte => observed >= threshold,
        VerificationCheckComparator.Eq => Math.Abs(observed - threshold) < 1e-9,
        _ => false,
    };

    public static string Wire(ActionType a) => Persistence.IncidentStore.Wire(a);

    [GeneratedRegex("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")]
    private static partial Regex NameRegex();

    [GeneratedRegex("^[A-Za-z0-9._-]{1,200}$")]
    private static partial Regex TopicRegex();

    [GeneratedRegex("^([0-9]{1,4}):([0-9]{1,18})-([0-9]{1,18})$")]
    private static partial Regex RangeRegex();

    [GeneratedRegex("^([0-9]{1,12})(Ki|Mi|Gi)?$")]
    private static partial Regex MemoryRegex();
}
