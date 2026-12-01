using System.Collections.Concurrent;
using System.Text.Json;
using NJsonSchema;

namespace Vigil.DlqAgent;

/// <summary>Validates JSON against the generated contract bundle at the A2A boundary (request in, results out).</summary>
public sealed class BundleValidator
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly JsonSchema _bundle;
    private readonly ConcurrentDictionary<string, JsonSchema> _schemas = new(StringComparer.Ordinal);

    private BundleValidator(JsonSchema bundle) => _bundle = bundle;

    public static BundleValidator Load(string? path = null) =>
        new(JsonSchema.FromFileAsync(path ?? Path.Combine(AppContext.BaseDirectory, "contracts", "vigil.bundle.json")).GetAwaiter().GetResult());

    public IReadOnlyList<string> Validate(string contract, string json)
    {
        var schema = _schemas.GetOrAdd(contract, name => _bundle.Definitions.TryGetValue(name, out var s)
            ? s
            : throw new ArgumentException($"No contract named {name} in the bundle", nameof(contract)));
        try
        {
            return [.. schema.Validate(json).Select(e => $"{e.Path}: {e.Kind}")];
        }
        catch (Newtonsoft.Json.JsonException)
        {
            return ["#: not valid JSON"];
        }
    }

    /// <summary>Validates, then deserializes into the generated type; null and the errors when invalid.</summary>
    public T? TryParse<T>(string json, out IReadOnlyList<string> errors)
        where T : class
    {
        errors = Validate(typeof(T).Name, json);
        return errors.Count == 0 ? JsonSerializer.Deserialize<T>(json, Json) : null;
    }

    /// <summary>Serializes a generated type and fails if the result breaks its contract (never emit an invalid result).</summary>
    public JsonElement ToElement<T>(T value)
    {
        var json = JsonSerializer.Serialize(value, Json);
        var errors = Validate(typeof(T).Name, json);
        if (errors.Count > 0)
        {
            throw new InvalidOperationException($"{typeof(T).Name} contract violation: {string.Join("; ", errors)}");
        }

        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.Clone();
    }
}
