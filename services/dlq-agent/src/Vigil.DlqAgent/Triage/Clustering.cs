using System.Text.Json;
using System.Text.Json.Nodes;
using Vigil.Dlq;
using Vigil.DlqAgent.Tools;

namespace Vigil.DlqAgent.Triage;

/// <summary>Sampled messages that share one <see cref="ErrorSignature"/>.</summary>
public sealed record FailureCluster(
    string Signature,
    string ErrorType,
    string ErrorMessage,
    IReadOnlyList<SampledMessage> Messages,
    IReadOnlyList<string> ShapePaths,
    SchemaDiff Diff)
{
    public bool InjectionFlagged => Messages.Any(m => m.Flags.Contains("possible_prompt_injection", StringComparer.Ordinal));
}

/// <summary>
/// How a payload's fields differ from the consumer schema: fields the schema does not know,
/// required fields the payload lacks, and renames that would line the two up (same parent,
/// same name ignoring case and separators). Deterministic hints for the LLM and the reviewer.
/// </summary>
public sealed record SchemaDiff(IReadOnlyList<string> UnknownFields, IReadOnlyList<string> MissingRequired, IReadOnlyList<(string From, string To)> CandidateRenames);

public static class Clustering
{
    /// <summary>Groups the sample by signature, largest cluster first.</summary>
    public static IReadOnlyList<FailureCluster> Cluster(IReadOnlyList<SampledMessage> sample, string consumerSchemaJson)
    {
        ArgumentNullException.ThrowIfNull(sample);
        var schema = SchemaPaths.From(consumerSchemaJson);
        return [.. sample
            .GroupBy(m => ErrorSignature.Compute(m.Message), StringComparer.Ordinal)
            .OrderByDescending(g => g.Count()).ThenBy(g => g.Key, StringComparer.Ordinal)
            .Select(g =>
            {
                var first = g.First().Message;
                var paths = Paths(first.Value);
                return new FailureCluster(
                    g.Key,
                    first.Header(DlqHeaders.ErrorType) ?? "unknown",
                    ErrorSignature.Normalize(first.Header(DlqHeaders.ErrorMessage) ?? string.Empty),
                    [.. g],
                    paths,
                    schema.Diff(paths));
            })];
    }

    private static IReadOnlyList<string> Paths(string? json)
    {
        try
        {
            return json is null ? [] : PayloadShape.Paths(JsonNode.Parse(json));
        }
        catch (JsonException)
        {
            return [];
        }
    }

    /// <summary>"items[].unit_price" → "/items/*/unit_price" (JsonTransform's pointer syntax).</summary>
    public static string ToPointer(string path) => "/" + path.Replace("[]", ".*", StringComparison.Ordinal).Replace('.', '/');
}

/// <summary>Field paths of a JSON Schema (objects and arrays of objects), in <see cref="PayloadShape"/> notation.</summary>
internal sealed class SchemaPaths
{
    private readonly HashSet<string> _all = new(StringComparer.Ordinal);
    private readonly HashSet<string> _required = new(StringComparer.Ordinal);

    public static SchemaPaths From(string schemaJson)
    {
        var s = new SchemaPaths();
        try
        {
            using var doc = JsonDocument.Parse(schemaJson);
            s.Walk(doc.RootElement, string.Empty, parentRequired: true, depth: 0);
        }
        catch (JsonException)
        {
            // An unreadable schema gives no hints; validation will still fail loudly.
        }

        return s;
    }

    private void Walk(JsonElement schema, string prefix, bool parentRequired, int depth)
    {
        if (depth > 6 || schema.ValueKind != JsonValueKind.Object)
        {
            return;
        }

        if (schema.TryGetProperty("items", out var items))
        {
            Walk(items, prefix + "[]", parentRequired, depth + 1);
        }

        if (!schema.TryGetProperty("properties", out var props) || props.ValueKind != JsonValueKind.Object)
        {
            return;
        }

        var required = schema.TryGetProperty("required", out var r) && r.ValueKind == JsonValueKind.Array
            ? r.EnumerateArray().Select(x => x.GetString()).OfType<string>().ToHashSet(StringComparer.Ordinal)
            : [];
        foreach (var p in props.EnumerateObject())
        {
            var path = prefix.Length == 0 ? p.Name : $"{prefix}.{p.Name}";
            _all.Add(path);
            var isRequired = parentRequired && required.Contains(p.Name);
            if (isRequired)
            {
                _required.Add(path);
            }

            Walk(p.Value, path, isRequired, depth + 1);
        }
    }

    public SchemaDiff Diff(IReadOnlyList<string> payloadPaths)
    {
        if (_all.Count == 0)
        {
            return new SchemaDiff([], [], []);
        }

        var present = payloadPaths.ToHashSet(StringComparer.Ordinal);
        var unknown = payloadPaths.Where(p => !_all.Contains(p) && !Ancestors(p).Any(a => !_all.Contains(a) && present.Contains(a))).ToList();
        var missing = _required.Where(p => !present.Contains(p) && Ancestors(p).All(present.Contains)).Order(StringComparer.Ordinal).ToList();
        var renames = new List<(string, string)>();
        foreach (var u in unknown)
        {
            var match = missing.FirstOrDefault(m => Parent(m) == Parent(u) && Canon(Leaf(m)) == Canon(Leaf(u)));
            if (match is not null)
            {
                renames.Add((u, match));
            }
        }

        return new SchemaDiff(unknown, missing, renames);
    }

    private static IEnumerable<string> Ancestors(string path)
    {
        for (var i = path.LastIndexOf('.'); i > 0; i = path.LastIndexOf('.', i - 1))
        {
            yield return path[..i].EndsWith("[]", StringComparison.Ordinal) ? path[..(i - 2)] : path[..i];
        }
    }

    private static string Parent(string path) => path.LastIndexOf('.') is var i and > 0 ? path[..i] : string.Empty;

    private static string Leaf(string path) => path[(path.LastIndexOf('.') + 1)..];

    private static string Canon(string name) => name.Replace("_", string.Empty, StringComparison.Ordinal).Replace("-", string.Empty, StringComparison.Ordinal).ToUpperInvariant();
}
