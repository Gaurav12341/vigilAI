using System.Text.Json;
using NJsonSchema;

namespace Vigil.Dlq;

/// <summary>
/// The consumer's contract (a JSON Schema from the registry). A fixed message counts as fixed
/// only if it passes this schema (CLAUDE.md §8.2), in the agent's sample check and again in the
/// executor before every replay.
/// </summary>
public sealed class ConsumerSchema
{
    private readonly JsonSchema _schema;

    private ConsumerSchema(JsonSchema schema) => _schema = schema;

    public static async Task<ConsumerSchema> FromJsonAsync(string schemaJson, CancellationToken ct = default)
    {
        // NJsonSchema reads draft-04..07 keywords; the consumer schemas use only those (the
        // 2020-12 $schema URI is informational for it).
        return new ConsumerSchema(await JsonSchema.FromJsonAsync(schemaJson, ct).ConfigureAwait(false));
    }

    /// <summary>Validation errors; empty when <paramref name="json"/> is valid.</summary>
    public IReadOnlyList<string> Validate(string json)
    {
        try
        {
            return [.. _schema.Validate(json).Select(e => $"{(string.IsNullOrEmpty(e.Path) ? "#" : e.Path)}: {e.Kind}")];
        }
        catch (Exception ex) when (ex is JsonException or Newtonsoft.Json.JsonException)
        {
            return ["#: not valid JSON"];
        }
    }
}
