using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Vigil.Dlq;

/// <summary>
/// The cluster key of a dead-lettered message: error type, the error message with its variable
/// parts masked, and a hash of the payload's shape (its set of field paths). Messages with the
/// same signature failed the same way on the same kind of payload, so one fix applies to all.
/// Deterministic: the agent (on a sample) and the executor (on every message) agree.
/// </summary>
public static partial class ErrorSignature
{
    public const int MaxMessageLength = 160;

    public static string Compute(DlqMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        var type = message.Header(DlqHeaders.ErrorType) is { Length: > 0 } t ? t : "unknown";
        var text = Normalize(message.Header(DlqHeaders.ErrorMessage) ?? string.Empty);
        return $"{type} | {text} | shape:{PayloadShape.Hash(message.Value)}";
    }

    /// <summary>
    /// Masks the parts of an error message that differ per message: quoted values, UUIDs, numbers,
    /// and tokens that contain digits (SKUs, ids, byte positions). Field names stay readable.
    /// </summary>
    public static string Normalize(string errorMessage)
    {
        var s = UuidRegex().Replace(errorMessage, "<id>");
        s = DoubleQuotedRegex().Replace(s, "\"<v>\"");
        s = TokenWithDigitRegex().Replace(s, "<v>");
        s = WhitespaceRegex().Replace(s, " ").Trim();
        return s.Length <= MaxMessageLength ? s : s[..MaxMessageLength];
    }

    [GeneratedRegex("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")]
    private static partial Regex UuidRegex();

    [GeneratedRegex("\"[^\"]*\"")]
    private static partial Regex DoubleQuotedRegex();

    // A run of word characters (and - . _) that contains at least one digit: 42, -1, SKU-7, 85.
    [GeneratedRegex(@"[\w.\-]*\d[\w.\-]*")]
    private static partial Regex TokenWithDigitRegex();

    [GeneratedRegex(@"\s+")]
    private static partial Regex WhitespaceRegex();
}

/// <summary>The shape of a JSON payload: its sorted, distinct field paths (array items as <c>[]</c>).</summary>
public static class PayloadShape
{
    public const string Unparseable = "unparseable";
    public const string Empty = "empty";

    public static IReadOnlyList<string> Paths(JsonNode? node)
    {
        var paths = new SortedSet<string>(StringComparer.Ordinal);
        Walk(node, string.Empty, paths);
        return [.. paths];
    }

    /// <summary>8 hex chars over <see cref="Paths"/>, or <see cref="Unparseable"/> / <see cref="Empty"/>.</summary>
    public static string Hash(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return Empty;
        }

        JsonNode? node;
        try
        {
            node = JsonNode.Parse(json);
        }
        catch (JsonException)
        {
            return Unparseable;
        }

        var joined = string.Join('\n', Paths(node));
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(joined)))[..8];
    }

    private static void Walk(JsonNode? node, string prefix, SortedSet<string> paths)
    {
        switch (node)
        {
            case JsonObject obj:
                foreach (var (name, child) in obj)
                {
                    var path = prefix.Length == 0 ? name : $"{prefix}.{name}";
                    paths.Add(path);
                    Walk(child, path, paths);
                }

                break;
            case JsonArray arr:
                foreach (var item in arr)
                {
                    Walk(item, prefix + "[]", paths);
                }

                break;
        }
    }
}
