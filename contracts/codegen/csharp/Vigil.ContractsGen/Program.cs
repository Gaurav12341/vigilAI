// Generates C# contract types from contracts/generated/vigil.bundle.json.
// Usage: dotnet run --project contracts/codegen/csharp/Vigil.ContractsGen -- <bundle.json> <output.cs>
using System.Globalization;
using System.Text.RegularExpressions;
using NJsonSchema;
using NJsonSchema.CodeGeneration;
using NJsonSchema.CodeGeneration.CSharp;

if (args.Length != 2)
{
    Console.Error.WriteLine("usage: Vigil.ContractsGen <bundle.json> <output.cs>");
    return 2;
}

var schema = await JsonSchema.FromFileAsync(args[0]).ConfigureAwait(false);

// NJsonSchema only emits types reachable from the root, so point an (excluded) root
// property at every definition.
schema.Type = JsonObjectType.Object;
foreach (var (name, definition) in schema.Definitions)
{
    schema.Properties[name] = new JsonSchemaProperty { Reference = definition };
}

var settings = new CSharpGeneratorSettings
{
    Namespace = "Vigil.Contracts",
    JsonLibrary = CSharpJsonLibrary.SystemTextJson,
    ClassStyle = CSharpClassStyle.Poco,
    GenerateNullableReferenceTypes = true,
    GenerateOptionalPropertiesAsNullable = true,
    GenerateDataAnnotations = true,
    RequiredPropertiesMustBeDefined = true,
    ArrayType = "System.Collections.Generic.List",
    ArrayInstanceType = "System.Collections.Generic.List",
    DictionaryType = "System.Collections.Generic.Dictionary",
    DictionaryInstanceType = "System.Collections.Generic.Dictionary",
    DateTimeType = "System.DateTimeOffset",
    ExcludedTypeNames = ["VigilContracts"],
    EnumNameGenerator = new PascalCaseEnumNameGenerator(),
};

var code = new CSharpGenerator(schema, settings).GenerateFile();

// System.Text.Json's JsonStringEnumConverter ignores [EnumMember]; .NET 9+ honours
// [JsonStringEnumMemberName], so wire-format values ("oom") round-trip exactly.
code = Regex.Replace(
    code,
    @"\[System\.Runtime\.Serialization\.EnumMember\(Value = @""([^""]*)""\)\]",
    "[System.Text.Json.Serialization.JsonStringEnumMemberName(\"$1\")]");

// Optional properties are generated as nullable; never emit them as `null` (the schemas
// do not allow null), omit them instead, as the Python and TS generators do.
code = Regex.Replace(
    code,
    @"(?m)^(\s+)(\[System\.Text\.Json\.Serialization\.JsonPropertyName\(""\w+""\)\]\r?\n)(\s+public [\w.<>, ]+\? \w+ \{ get; set; \})",
    "$1[System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]\n$1$2$3");

// Normalise line endings so regeneration is byte-identical across OSes (CI drift check).
await File.WriteAllTextAsync(args[1], code.ReplaceLineEndings("\n")).ConfigureAwait(false);
Console.WriteLine($"csharp: wrote {args[1]}");
return 0;

/// <summary>snake_case / kebab-case enum values become PascalCase members (crashloop_bad_config → CrashloopBadConfig).</summary>
internal sealed class PascalCaseEnumNameGenerator : IEnumNameGenerator
{
    public string Generate(int index, string? name, object? value, JsonSchema schema)
    {
        var raw = name ?? value?.ToString() ?? $"Value{index}";
        var parts = raw.Split(['_', '-', ' ', '.'], StringSplitOptions.RemoveEmptyEntries);
        return string.Concat(parts.Select(p => char.ToUpper(p[0], CultureInfo.InvariantCulture) + p[1..]));
    }
}
