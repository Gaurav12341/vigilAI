using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using NJsonSchema;

namespace Vigil.Contracts.Tests;

/// <summary>
/// Cross-language conformance: the shared examples in contracts/examples must
/// deserialize into the generated C# types and re-serialize to semantically identical
/// JSON; the source schemas must reject the invalid examples.
/// </summary>
public sealed class ConformanceTests
{
    private static readonly string ContractsDir = FindContractsDir();

    public static TheoryData<string> ValidExamples() => Files("valid");

    public static TheoryData<string> InvalidExamples() => Files("invalid");

    [Theory]
    [MemberData(nameof(ValidExamples))]
    public async Task ValidExampleRoundTripsThroughGeneratedType(string file)
    {
        var typeName = Path.GetFileName(file).Split('.')[0];
        var type = typeof(Diagnosis).Assembly.GetType($"Vigil.Contracts.{typeName}")
            ?? throw new InvalidOperationException($"No generated type Vigil.Contracts.{typeName}");
        var original = await File.ReadAllTextAsync(file, TestContext.Current.CancellationToken);

        var obj = JsonSerializer.Deserialize(original, type);
        var roundTripped = JsonSerializer.Serialize(obj, type);

        Assert.True(
            SemanticallyEqual(JsonNode.Parse(original), JsonNode.Parse(roundTripped)),
            $"round trip changed the payload:\n{original}\n---\n{roundTripped}");
        var errors = (await SchemaFor(typeName)).Validate(roundTripped);
        Assert.Empty(errors);
    }

    [Theory]
    [MemberData(nameof(InvalidExamples))]
    public async Task InvalidExampleIsRejectedBySchema(string file)
    {
        var typeName = Path.GetFileName(file).Split('.')[0];
        var json = await File.ReadAllTextAsync(file, TestContext.Current.CancellationToken);

        var errors = (await SchemaFor(typeName)).Validate(json);

        Assert.NotEmpty(errors);
    }

    [Fact]
    public void EnumsUseWireFormatValues()
    {
        var json = JsonSerializer.Serialize(new Diagnosis { Category = RcaCategory.ConsumerLagPoisonMessage });
        Assert.Contains("\"category\":\"consumer_lag_poison_message\"", json, StringComparison.Ordinal);
    }

    private static readonly Lazy<Task<JsonSchema>> Bundle = new(
        () => JsonSchema.FromFileAsync(Path.Combine(ContractsDir, "generated", "vigil.bundle.json")));

    /// <summary>
    /// Validates against the generated bundle (draft-07 <c>definitions</c>): NJsonSchema cannot
    /// resolve 2020-12 <c>$defs</c> refs. The Python suite validates the source schemas directly.
    /// </summary>
    private static async Task<JsonSchema> SchemaFor(string title)
    {
        var bundle = await Bundle.Value;
        return bundle.Definitions.TryGetValue(title, out var schema)
            ? schema
            : throw new InvalidOperationException($"No contract named {title} in bundle");
    }

    /// <summary>Structural equality that treats 0 and 0.0, and equal instants in different offsets, as equal.</summary>
    private static bool SemanticallyEqual(JsonNode? a, JsonNode? b) => (a, b) switch
    {
        (null, null) => true,
        (JsonObject oa, JsonObject ob) => oa.Count == ob.Count
            && oa.All(kv => ob.TryGetPropertyValue(kv.Key, out var v) && SemanticallyEqual(kv.Value, v)),
        (JsonArray xa, JsonArray xb) => xa.Count == xb.Count && xa.Zip(xb).All(p => SemanticallyEqual(p.First, p.Second)),
        (JsonValue va, JsonValue vb) => ValuesEqual(va, vb),
        _ => false,
    };

    private static bool ValuesEqual(JsonValue a, JsonValue b)
    {
        if (a.TryGetValue<decimal>(out var da) && b.TryGetValue<decimal>(out var db))
        {
            return da == db;
        }

        if (a.TryGetValue<string>(out var sa) && b.TryGetValue<string>(out var sb))
        {
            if (sa == sb)
            {
                return true;
            }

            return DateTimeOffset.TryParse(sa, CultureInfo.InvariantCulture, DateTimeStyles.None, out var ta)
                && DateTimeOffset.TryParse(sb, CultureInfo.InvariantCulture, DateTimeStyles.None, out var tb)
                && ta == tb;
        }

        return JsonNode.DeepEquals(a, b);
    }

    private static TheoryData<string> Files(string kind)
    {
        var data = new TheoryData<string>();
        foreach (var f in Directory.GetFiles(Path.Combine(ContractsDir, "examples", kind), "*.json").Order(StringComparer.Ordinal))
        {
            data.Add(f);
        }

        return data;
    }

    private static string FindContractsDir([CallerFilePath] string here = "")
    {
        var dir = new DirectoryInfo(Path.GetDirectoryName(here)!);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "schemas", "common.schema.json")))
        {
            dir = dir.Parent;
        }

        return dir?.FullName ?? throw new InvalidOperationException("contracts/ directory not found");
    }
}
