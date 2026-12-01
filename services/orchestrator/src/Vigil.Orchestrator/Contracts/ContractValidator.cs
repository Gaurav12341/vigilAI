using System.Collections.Concurrent;
using System.Text.Json;
using NJsonSchema;
using Vigil.Contracts;

namespace Vigil.Orchestrator.Contracts;

/// <summary>Thrown when inbound or outbound JSON does not match its contract.</summary>
public sealed class ContractViolationException(string contract, IReadOnlyList<string> errors)
    : Exception($"{contract} contract violation: {string.Join("; ", errors)}")
{
    public string Contract { get; } = contract;

    public IReadOnlyList<string> Errors { get; } = errors;
}

/// <summary>
/// Validates JSON against the generated contract bundle at the service boundary.
/// System.Text.Json does not enforce <c>required</c> or <c>additionalProperties: false</c>
/// (contracts/README.md), so every inbound message is checked here before it is deserialized,
/// and every outbound payload before it reaches the outbox.
/// </summary>
public sealed class ContractValidator
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly JsonSchema _bundle;
    private readonly ConcurrentDictionary<string, JsonSchema> _schemas = new(StringComparer.Ordinal);

    private ContractValidator(JsonSchema bundle) => _bundle = bundle;

    public static async Task<ContractValidator> LoadAsync(string? bundlePath = null)
    {
        bundlePath ??= Path.Combine(AppContext.BaseDirectory, "contracts", "vigil.bundle.json");
        return new ContractValidator(await JsonSchema.FromFileAsync(bundlePath));
    }

    public static ContractValidator Load(string? bundlePath = null) => LoadAsync(bundlePath).GetAwaiter().GetResult();

    /// <summary>Validation errors (empty when valid). The contract name is the generated type name.</summary>
    public IReadOnlyList<string> Validate(string contract, string json)
    {
        var schema = _schemas.GetOrAdd(contract, name => _bundle.Definitions.TryGetValue(name, out var s)
            ? s
            : throw new ArgumentException($"No contract named {name} in the bundle", nameof(contract)));
        return [.. schema.Validate(json).Select(e => $"{e.Path}: {e.Kind}")];
    }

    /// <summary>Validates, then deserializes into the generated type.</summary>
    public T Parse<T>(string json)
    {
        var name = typeof(T).Name;
        var errors = Validate(name, json);
        if (errors.Count > 0)
        {
            throw new ContractViolationException(name, errors);
        }

        return JsonSerializer.Deserialize<T>(json, Json)
            ?? throw new ContractViolationException(name, ["null payload"]);
    }

    /// <summary>Serializes a generated type and validates the result (never publish an invalid event).</summary>
    public string Serialize<T>(T value)
    {
        var json = JsonSerializer.Serialize(value, Json);
        var errors = Validate(typeof(T).Name, json);
        return errors.Count > 0 ? throw new ContractViolationException(typeof(T).Name, errors) : json;
    }

    /// <summary>Contract types this validator knows; used by tests.</summary>
    public static IReadOnlyList<Type> KnownContracts { get; } =
        [typeof(Signal), typeof(IncidentStateChanged), typeof(AgentStep), typeof(Diagnosis), typeof(InvestigationRequest), typeof(DlqTriageRequest), typeof(DlqFix)];
}
