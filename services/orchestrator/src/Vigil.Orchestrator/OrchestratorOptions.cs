using System.ComponentModel.DataAnnotations;

namespace Vigil.Orchestrator;

/// <summary>Orchestrator configuration, bound from the <c>Orchestrator</c> section / <c>Orchestrator__*</c> env vars.</summary>
public sealed class OrchestratorOptions
{
    public const string Section = "Orchestrator";

    [Required]
    public string KafkaBootstrap { get; set; } = "localhost:9092";

    /// <summary>Consumer group of the workflow side (signals → incidents).</summary>
    [Required]
    public string ConsumerGroup { get; set; } = "vigil-orchestrator";

    /// <summary>A2A JSON-RPC endpoint of rca-agent.</summary>
    [Required]
    public Uri RcaAgentUrl { get; set; } = new("http://localhost:8001/a2a");

    /// <summary>"lite" (Compose, no Kubernetes API) or "full" (kind). Passed to agents.</summary>
    public string Environment { get; set; } = "lite";

    /// <summary>A repeat of the same alert fingerprint inside this window is not a new signal.</summary>
    [Range(0, 86_400)]
    public int SignalDedupeWindowSeconds { get; set; } = 600;

    [Range(10, 3600)]
    public int IncidentWallTimeSeconds { get; set; } = 600;

    /// <summary>Max agent steps (thoughts, tool calls, results, LLM calls) recorded per incident.</summary>
    [Range(1, 500)]
    public int MaxStepsPerIncident { get; set; } = 80;

    [Range(1, 50)]
    public int MaxToolCalls { get; set; } = 10;

    [Range(1000, 1_000_000)]
    public int MaxLlmTokens { get; set; } = 120_000;

    /// <summary>How often the investigate step polls the agent task (A2A tasks/get).</summary>
    [Range(100, 60_000)]
    public int AgentPollIntervalMs { get; set; } = 1500;

    [Range(10, 10_000)]
    public int OutboxPollIntervalMs { get; set; } = 250;

    [Range(1, 64)]
    public int MaxConcurrentIncidents { get; set; } = 4;
}
