using System.Collections.Concurrent;
using System.Globalization;
using Shopflow.Faults;

namespace Shopflow.Config;

/// <summary>
/// Live-tunable settings (the "deployed config" of this demo app). Starts from the environment
/// (DB_POOL_SIZE) and is changed at runtime through <c>PUT /admin/config/{key}</c>, which is what
/// Vigil's deterministic executor calls for <c>apply_config</c> in the lite profile (on kind the
/// same keys come from the Deployment's env). The <c>bad_pool_size</c> fault is modelled as a bad
/// value being deployed: enabling it writes <c>DB_POOL_SIZE=size</c>, so a later apply_config can
/// really fix it; disabling it restores the environment value.
/// Like the fault flags, the values live in memory: a restart resets them to the environment.
/// </summary>
public sealed class RuntimeConfig
{
    public const string DbPoolSize = "DB_POOL_SIZE";

    /// <summary>Allow-listed keys and their inclusive bounds.</summary>
    public static readonly IReadOnlyDictionary<string, (int Min, int Max)> Keys = new Dictionary<string, (int, int)>(StringComparer.Ordinal)
    {
        [DbPoolSize] = (1, 200),
    };

    private readonly ConcurrentDictionary<string, int> _values = new(StringComparer.Ordinal);
    private readonly Dictionary<string, int> _defaults;

    public RuntimeConfig(IConfiguration config, FaultRegistry faults)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(faults);
        _defaults = new Dictionary<string, int>(StringComparer.Ordinal)
        {
            [DbPoolSize] = Math.Clamp(config.GetValue(DbPoolSize, 20), Keys[DbPoolSize].Min, Keys[DbPoolSize].Max),
        };
        ResetToDefaults();
        faults.Changed += OnFaultChanged;
    }

    /// <summary>The environment value of <paramref name="key"/> (what a restart goes back to).</summary>
    public int Default(string key) => _defaults[key];

    public int Get(string key) => _values[key];

    public IReadOnlyDictionary<string, int> Snapshot() => _values.OrderBy(kv => kv.Key, StringComparer.Ordinal).ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);

    /// <summary>Sets an allow-listed key. Returns an error, or null when applied.</summary>
    public string? TrySet(string key, string value)
    {
        if (!Keys.TryGetValue(key, out var bounds))
        {
            return $"unknown config key '{key}'";
        }

        if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var n) || n < bounds.Min || n > bounds.Max)
        {
            return $"{key} must be an integer in [{bounds.Min}, {bounds.Max}]";
        }

        _values[key] = n;
        return null;
    }

    public void ResetToDefaults()
    {
        foreach (var (k, v) in _defaults)
        {
            _values[k] = v;
        }
    }

    private void OnFaultChanged(FaultKind kind, FaultState? state)
    {
        if (kind != FaultKind.BadPoolSize)
        {
            return;
        }

        if (state is { Enabled: true } s && int.TryParse(s.Params["size"], NumberStyles.None, CultureInfo.InvariantCulture, out var size))
        {
            _values[DbPoolSize] = Math.Clamp(size, Keys[DbPoolSize].Min, Keys[DbPoolSize].Max);
        }
        else
        {
            _values[DbPoolSize] = _defaults[DbPoolSize];
        }
    }
}
