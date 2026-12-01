using System.ComponentModel.DataAnnotations;

namespace Vigil.DlqAgent;

/// <summary>Configuration from environment variables (CLAUDE.md §14). The agent has no write credentials of any kind.</summary>
public sealed class DlqAgentOptions
{
    /// <summary>mcp-tools Streamable HTTP endpoint (read-only tools).</summary>
    [Required]
    public Uri McpUrl { get; set; } = new("http://localhost:8003/mcp");

    /// <summary>OpenAI-compatible base URL (the LiteLLM proxy).</summary>
    [Required]
    public Uri LlmBaseUrl { get; set; } = new("http://localhost:4000");

    public string LlmApiKey { get; set; } = "unused";

    [Required]
    public string LlmModel { get; set; } = "vigil-default";

    [Range(1, 600)]
    public int LlmTimeoutSeconds { get; set; } = 60;

    /// <summary>URL advertised in the agent card.</summary>
    [Required]
    public Uri PublicUrl { get; set; } = new("http://localhost:8002");

    /// <summary>Most clusters sent to the LLM per task; the rest are escalated.</summary>
    [Range(1, 20)]
    public int MaxClusters { get; set; } = 5;

    /// <summary>Example payloads per cluster shown to the LLM.</summary>
    [Range(1, 5)]
    public int ExamplesPerCluster { get; set; } = 2;

    /// <summary>Binds from plain env vars (MCP_URL, LLM_BASE_URL, ...), like the Python agents.</summary>
    public static DlqAgentOptions FromConfiguration(IConfiguration config)
    {
        ArgumentNullException.ThrowIfNull(config);
        var o = new DlqAgentOptions();
        Uri? U(string key) => config[key] is { Length: > 0 } v ? new Uri(v) : null;
        o.McpUrl = U("MCP_URL") ?? o.McpUrl;
        o.LlmBaseUrl = U("LLM_BASE_URL") ?? o.LlmBaseUrl;
        o.PublicUrl = U("PUBLIC_URL") ?? o.PublicUrl;
        o.LlmApiKey = config["LLM_API_KEY"] is { Length: > 0 } k ? k : o.LlmApiKey;
        o.LlmModel = config["LLM_MODEL"] is { Length: > 0 } m ? m : o.LlmModel;
        if (int.TryParse(config["LLM_TIMEOUT_SECONDS"], System.Globalization.CultureInfo.InvariantCulture, out var t))
        {
            o.LlmTimeoutSeconds = t;
        }

        return o;
    }
}
