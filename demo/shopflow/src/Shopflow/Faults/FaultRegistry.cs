using System.Collections.Concurrent;
using System.Globalization;

namespace Shopflow.Faults;

/// <summary>The seedable bugs. Each maps to one or more Vigil RCA/DLQ categories.</summary>
public enum FaultKind
{
    /// <summary>Every request retains memory that is never freed → working set grows until OOM.</summary>
    MemoryLeak,

    /// <summary>Order lookups take <c>delayMs</c> longer in the database → latency_db_slow_query.</summary>
    SlowQuery,

    /// <summary>The producer emits malformed messages (<c>variant</c>: schema_drift | invalid_payload) → DLQ.</summary>
    PoisonMessage,

    /// <summary>Customer order listing issues one query per order → latency.</summary>
    NPlusOne,

    /// <summary>The database connection pool is capped at <c>size</c> connections → pool contention.</summary>
    BadPoolSize,

    /// <summary>
    /// The fulfillment consumer's downstream call takes <c>delayMs</c> per message → consumer lag.
    /// With <c>timeoutMs</c> &gt; 0 the consumer gives up on the call after that long; after
    /// <c>attempts</c> timeouts the message is dead-lettered as downstream_timeout.
    /// </summary>
    SlowDownstream,

    /// <summary>
    /// A bug in fulfillment code: orders of every <c>everyNth</c> customer id hit a null loyalty tier
    /// and throw; after a few attempts they are dead-lettered as a processing error (code_bug).
    /// </summary>
    ConsumerBug,
}

public sealed record FaultState(bool Enabled, IReadOnlyDictionary<string, string> Params);

/// <summary>
/// Runtime fault flags. Toggled only through the admin API (or env at startup).
/// Deliberately emits NO telemetry (no metrics, logs or spans): Vigil's agents must find the
/// cause from symptoms, not by reading which flag the eval harness flipped.
/// </summary>
public sealed class FaultRegistry
{
    private static readonly IReadOnlyDictionary<string, string> NoParams = new Dictionary<string, string>();
    private readonly ConcurrentDictionary<FaultKind, FaultState> _faults = new();

    public static IReadOnlyDictionary<FaultKind, IReadOnlyDictionary<string, string>> Defaults { get; } =
        new Dictionary<FaultKind, IReadOnlyDictionary<string, string>>
        {
            [FaultKind.MemoryLeak] = new Dictionary<string, string> { ["bytesPerRequest"] = "32768" },
            [FaultKind.SlowQuery] = new Dictionary<string, string> { ["delayMs"] = "800" },
            [FaultKind.PoisonMessage] = new Dictionary<string, string> { ["variant"] = "schema_drift", ["rate"] = "1.0" },
            [FaultKind.NPlusOne] = NoParams,
            [FaultKind.BadPoolSize] = new Dictionary<string, string> { ["size"] = "1" },
            [FaultKind.SlowDownstream] = new Dictionary<string, string> { ["delayMs"] = "2000", ["timeoutMs"] = "0", ["attempts"] = "3" },
            [FaultKind.ConsumerBug] = new Dictionary<string, string> { ["everyNth"] = "1" },
        };

    public bool IsEnabled(FaultKind kind) => _faults.TryGetValue(kind, out var s) && s.Enabled;

    public void Set(FaultKind kind, bool enabled, IReadOnlyDictionary<string, string>? parameters = null)
    {
        var merged = new Dictionary<string, string>(Defaults[kind]);
        foreach (var (k, v) in parameters ?? NoParams)
        {
            if (!merged.ContainsKey(k))
            {
                throw new ArgumentException($"Unknown parameter '{k}' for fault {kind}.", nameof(parameters));
            }

            merged[k] = v;
        }

        _faults[kind] = new FaultState(enabled, merged);
    }

    public void ResetAll() => _faults.Clear();

    public FaultState Get(FaultKind kind) =>
        _faults.TryGetValue(kind, out var s) ? s : new FaultState(false, Defaults[kind]);

    public IReadOnlyDictionary<FaultKind, FaultState> Snapshot() =>
        Enum.GetValues<FaultKind>().ToDictionary(k => k, Get);

    public int GetInt(FaultKind kind, string param) =>
        int.Parse(Get(kind).Params[param], NumberStyles.Integer, CultureInfo.InvariantCulture);

    public double GetDouble(FaultKind kind, string param) =>
        double.Parse(Get(kind).Params[param], NumberStyles.Float, CultureInfo.InvariantCulture);

    public string GetString(FaultKind kind, string param) => Get(kind).Params[param];

    /// <summary>snake_case wire name used by the admin API and env vars (e.g. slow_query).</summary>
    public static string WireName(FaultKind kind) =>
        string.Concat(kind.ToString().Select((c, i) => i > 0 && char.IsUpper(c) ? "_" + char.ToLowerInvariant(c) : char.ToLowerInvariant(c).ToString()));

    public static bool TryParseWireName(string wireName, out FaultKind kind)
    {
        foreach (var k in Enum.GetValues<FaultKind>())
        {
            if (WireName(k) == wireName)
            {
                kind = k;
                return true;
            }
        }

        kind = default;
        return false;
    }
}
