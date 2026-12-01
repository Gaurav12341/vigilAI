using System.Text.Json;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Vigil.Dlq;

namespace Vigil.DlqAgent.Tools;

/// <summary>One sampled DLQ message. <see cref="Flags"/> come from mcp-tools (e.g. possible_prompt_injection).</summary>
public sealed record SampledMessage(DlqMessage Message, IReadOnlyList<string> Flags);

/// <summary>A bounded DLQ sample. <see cref="Skipped"/> counts items mcp-tools truncated (unusable for validation).</summary>
public sealed record DlqSample(string Topic, long Depth, IReadOnlyList<SampledMessage> Messages, int Skipped, string Boundary);

/// <summary>A tool call the server refused or failed (MCP <c>isError</c>).</summary>
public sealed class ToolCallException(string tool, string message) : Exception($"{tool}: {message}")
{
    public string Tool { get; } = tool;
}

/// <summary>The two read-only mcp-tools calls the DLQ skill needs. Tests substitute a fake.</summary>
public interface IDlqToolbox : IAsyncDisposable
{
    /// <summary>The newest <paramref name="limit"/> messages, or [offset, offset+limit) of one partition.</summary>
    Task<DlqSample> PeekDlqAsync(string topic, int limit, int? partition, long? offset, CancellationToken ct);

    /// <summary>The consumer's JSON Schema text from the registry.</summary>
    Task<string> GetSchemaAsync(string group, string artifactId, CancellationToken ct);
}

public interface IDlqToolboxFactory
{
    Task<IDlqToolbox> ConnectAsync(CancellationToken ct);
}

/// <summary>Connects to mcp-tools over Streamable HTTP (MCP C# SDK).</summary>
public sealed class McpDlqToolboxFactory(IHttpClientFactory http, DlqAgentOptions options, ILoggerFactory loggers) : IDlqToolboxFactory
{
    public const string HttpClientName = "mcp";

    public async Task<IDlqToolbox> ConnectAsync(CancellationToken ct)
    {
        var transport = new HttpClientTransport(
            new HttpClientTransportOptions { Endpoint = options.McpUrl, Name = "mcp-tools", TransportMode = HttpTransportMode.StreamableHttp },
            http.CreateClient(HttpClientName), loggers, ownsHttpClient: true);
        var client = await McpClient.CreateAsync(transport, new McpClientOptions
        {
            ClientInfo = new Implementation { Name = "dlq-agent", Version = "1.0.0" },
        }, loggers, ct);
        return new McpDlqToolbox(client);
    }
}

public sealed class McpDlqToolbox(McpClient client) : IDlqToolbox
{
    public const string PeekTool = "kafka.peek_dlq";
    public const string SchemaTool = "kafka.schema_lookup";

    public ValueTask DisposeAsync() => client.DisposeAsync();

    public async Task<DlqSample> PeekDlqAsync(string topic, int limit, int? partition, long? offset, CancellationToken ct)
    {
        var args = new Dictionary<string, object?> { ["topic"] = topic, ["limit"] = limit, ["from"] = "latest" };
        if (partition is not null && offset is not null)
        {
            args["partition"] = partition;
            args["offset"] = offset;
        }

        var result = await CallAsync(PeekTool, args, ct);
        return ParsePeek(topic, result);
    }

    public async Task<string> GetSchemaAsync(string group, string artifactId, CancellationToken ct)
    {
        var result = await CallAsync(SchemaTool, new Dictionary<string, object?> { ["group"] = group, ["artifactId"] = artifactId }, ct);
        return result.TryGetProperty("schema", out var schema) && schema.ValueKind == JsonValueKind.Object
            ? schema.GetRawText()
            : throw new ToolCallException(SchemaTool, "no schema in the result");
    }

    private async Task<JsonElement> CallAsync(string tool, Dictionary<string, object?> args, CancellationToken ct)
    {
        var result = await client.CallToolAsync(tool, args, cancellationToken: ct);
        if (result.IsError == true)
        {
            throw new ToolCallException(tool, string.Join(" ", result.Content.OfType<TextContentBlock>().Select(t => t.Text)));
        }

        return result.StructuredContent ?? throw new ToolCallException(tool, "no structured content");
    }

    /// <summary>
    /// Reads kafka.peek_dlq's result: <c>messages</c> is an untrusted_data block whose items carry
    /// <c>text</c> = JSON {key, headers, value} plus trusted partition/offset metadata.
    /// </summary>
    internal static DlqSample ParsePeek(string topic, JsonElement result)
    {
        var depth = result.TryGetProperty("depth", out var d) && d.ValueKind == JsonValueKind.Number ? (long)d.GetDouble() : 0;
        var block = result.GetProperty("messages");
        var boundary = block.TryGetProperty("boundary", out var b) ? b.GetString() ?? string.Empty : string.Empty;
        var messages = new List<SampledMessage>();
        var skipped = 0;
        foreach (var item in block.GetProperty("items").EnumerateArray())
        {
            // Truncated or binary (base64) payloads cannot be checked byte-for-byte like the executor will.
            if ((item.TryGetProperty("truncated", out var t) && t.ValueKind == JsonValueKind.True)
                || (item.TryGetProperty("valueEncoding", out var enc) && enc.GetString() == "base64"))
            {
                skipped++;
                continue;
            }

            try
            {
                using var body = JsonDocument.Parse(item.GetProperty("text").GetString() ?? "{}");
                var root = body.RootElement;
                var headers = new Dictionary<string, string>(StringComparer.Ordinal);
                if (root.TryGetProperty("headers", out var h) && h.ValueKind == JsonValueKind.Object)
                {
                    foreach (var p in h.EnumerateObject())
                    {
                        headers[p.Name] = p.Value.ValueKind == JsonValueKind.String ? p.Value.GetString()! : p.Value.GetRawText();
                    }
                }

                var message = new DlqMessage(
                    (int)item.GetProperty("partition").GetDouble(),
                    (long)item.GetProperty("offset").GetDouble(),
                    root.TryGetProperty("key", out var k) && k.ValueKind == JsonValueKind.String ? k.GetString() : null,
                    headers,
                    root.TryGetProperty("value", out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null);
                var flags = item.TryGetProperty("flags", out var f) && f.ValueKind == JsonValueKind.Array
                    ? f.EnumerateArray().Select(x => x.GetString() ?? string.Empty).ToList()
                    : [];
                messages.Add(new SampledMessage(message, flags));
            }
            catch (Exception ex) when (ex is JsonException or KeyNotFoundException or FormatException or InvalidOperationException)
            {
                skipped++;
            }
        }

        return new DlqSample(topic, depth, messages, skipped, boundary);
    }
}
