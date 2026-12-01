using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Vigil.Contracts;

namespace Vigil.Dlq;

/// <summary>A transform that cannot be applied to a payload (or is not allowed at all).</summary>
public sealed class TransformException(string message) : Exception(message);

/// <summary>
/// Declarative JSON transform (CLAUDE.md §8.2: no arbitrary code execution). A fix is a short list
/// of <see cref="TransformOp"/> steps over JSON Pointers:
/// <list type="bullet">
/// <item><c>rename</c> a field within the same object (<c>/customer_id</c> → <c>/customerId</c>),</item>
/// <item><c>set</c> a field to a JSON value, <c>remove</c> a field,</item>
/// <item><c>cast</c> a field to string | number | integer | boolean.</item>
/// </list>
/// One extension to RFC 6901: a <c>*</c> segment means "every element of this array", so
/// <c>/items/*/unit_price</c> addresses the field in each item. Ops run in order on a copy.
/// </summary>
public static class JsonTransform
{
    public const int MaxOps = 20;
    public const int MaxPathDepth = 8;

    private static readonly string[] CastTypes = ["string", "number", "integer", "boolean"];

    /// <summary>Static checks that need no payload. Returns an error, or null if the ops are well-formed.</summary>
    public static string? Check(IReadOnlyList<TransformOp> ops)
    {
        ArgumentNullException.ThrowIfNull(ops);
        if (ops.Count > MaxOps)
        {
            return $"at most {MaxOps} transform ops are allowed (got {ops.Count})";
        }

        for (var i = 0; i < ops.Count; i++)
        {
            var error = CheckOp(ops[i]);
            if (error is not null)
            {
                return $"op {i + 1} ({Wire(ops[i].Op)} {ops[i].Path}): {error}";
            }
        }

        return null;
    }

    private static string? CheckOp(TransformOp op)
    {
        if (!TryParse(op.Path, out var path, out var error))
        {
            return error;
        }

        if (path[^1] == "*")
        {
            return "the last segment must name a field, not *";
        }

        switch (op.Op)
        {
            case TransformOpOp.Rename:
                if (!TryParse(op.To, out var to, out error))
                {
                    return "to: " + error;
                }

                return to.Length != path.Length || !to.AsSpan(0, to.Length - 1).SequenceEqual(path.AsSpan(0, path.Length - 1)) || to[^1] == "*"
                    ? "rename keeps the field in the same object (only the last segment may change)"
                    : to[^1] == path[^1] ? "rename to the same name" : null;
            case TransformOpOp.Set:
                if (op.Value is null)
                {
                    return "set needs a JSON-encoded value";
                }

                try
                {
                    JsonNode.Parse(op.Value);
                    return null;
                }
                catch (JsonException)
                {
                    return "value is not valid JSON";
                }

            case TransformOpOp.Remove:
                return null;
            case TransformOpOp.Cast:
                return op.To is not null && CastTypes.Contains(op.To, StringComparer.Ordinal) ? null : "cast to must be string, number, integer or boolean";
            default:
                return "unknown op";
        }
    }

    /// <summary>Applies <paramref name="ops"/> to a copy of <paramref name="payload"/>. Throws <see cref="TransformException"/>.</summary>
    public static JsonNode Apply(IReadOnlyList<TransformOp> ops, JsonNode payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        var error = Check(ops);
        if (error is not null)
        {
            throw new TransformException(error);
        }

        var doc = payload.DeepClone();
        foreach (var op in ops)
        {
            var path = Segments(op.Path);
            foreach (var parent in Parents(doc, path[..^1]))
            {
                ApplyAt(op, parent, path[^1]);
            }
        }

        return doc;
    }

    private static void ApplyAt(TransformOp op, JsonObject parent, string field)
    {
        switch (op.Op)
        {
            case TransformOpOp.Rename:
                var to = Segments(op.To);
                if (!parent.ContainsKey(field))
                {
                    return; // nothing to rename in this object
                }

                if (parent.ContainsKey(to[^1]))
                {
                    throw new TransformException($"rename {op.Path} → {op.To}: target field already exists");
                }

                var value = parent[field];
                parent.Remove(field);
                parent[to[^1]] = value;
                break;
            case TransformOpOp.Set:
                parent[field] = JsonNode.Parse(op.Value!);
                break;
            case TransformOpOp.Remove:
                parent.Remove(field);
                break;
            case TransformOpOp.Cast:
                if (parent.ContainsKey(field))
                {
                    parent[field] = Cast(parent[field], op.To!, op.Path);
                }

                break;
        }
    }

    private static JsonValue Cast(JsonNode? node, string type, string path)
    {
        if (node is not JsonValue value)
        {
            throw new TransformException($"cast {path}: only scalar values can be cast");
        }

        var text = value.GetValueKind() == JsonValueKind.String ? value.GetValue<string>() : value.ToJsonString();
        switch (type)
        {
            case "string":
                return JsonValue.Create(text);
            case "integer" when long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l):
                return JsonValue.Create(l);
            case "integer" when decimal.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) && d == decimal.Truncate(d):
                return JsonValue.Create((long)d);
            case "number" when decimal.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var n):
                return JsonValue.Create(n);
            case "boolean" when bool.TryParse(text, out var b):
                return JsonValue.Create(b);
            default:
                throw new TransformException($"cast {path}: '{Truncate(text)}' is not a valid {type}");
        }
    }

    /// <summary>Every object the parent path resolves to (several when it contains <c>*</c>).</summary>
    private static List<JsonObject> Parents(JsonNode root, string[] parentPath)
    {
        IEnumerable<JsonNode?> current = [root];
        foreach (var segment in parentPath)
        {
            current = segment == "*"
                ? current.OfType<JsonArray>().SelectMany(a => a)
                : current.Select(n => n switch
                {
                    JsonObject o => o[segment],
                    JsonArray a when int.TryParse(segment, NumberStyles.None, CultureInfo.InvariantCulture, out var i) && i < a.Count => a[i],
                    _ => null,
                });
        }

        return current.OfType<JsonObject>().ToList();
    }

    /// <summary>Segments of a pointer that <see cref="Check"/> already accepted.</summary>
    private static string[] Segments(string? pointer) =>
        TryParse(pointer, out var segments, out var error) ? segments : throw new TransformException(error!);

    private static bool TryParse(string? pointer, out string[] segments, out string? error)
    {
        segments = [];
        if (pointer is null || pointer.Length < 2 || pointer[0] != '/')
        {
            error = "must be a JSON Pointer such as /customerId";
            return false;
        }

        segments = [.. pointer[1..].Split('/').Select(s => s.Replace("~1", "/", StringComparison.Ordinal).Replace("~0", "~", StringComparison.Ordinal))];
        if (segments.Length > MaxPathDepth || segments.Any(s => s.Length == 0))
        {
            error = $"must have 1..{MaxPathDepth} non-empty segments";
            return false;
        }

        error = null;
        return true;
    }

    private static string Truncate(string s) => s.Length <= 40 ? s : s[..40] + "…";

    public static string Wire(TransformOpOp op) => op.ToString().ToLowerInvariant();
}
