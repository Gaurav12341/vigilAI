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
    public int MaxToolCalls { get; set; } = 6;

    [Range(1000, 1_000_000)]
    public int MaxLlmTokens { get; set; } = 60_000;

    /// <summary>How often the investigate step polls the agent task (A2A tasks/get).</summary>
    [Range(100, 60_000)]
    public int AgentPollIntervalMs { get; set; } = 1500;

    [Range(10, 10_000)]
    public int OutboxPollIntervalMs { get; set; } = 250;

    [Range(1, 64)]
    public int MaxConcurrentIncidents { get; set; } = 4;

    // ------------------------------------------------------------------ Phase 4: policy + executor

    /// <summary><c>AUTO_APPROVE</c>: let policy approve low-risk actions in namespace shopflow (default: humans approve all).</summary>
    public bool AutoApprove { get; set; }

    /// <summary>Consumer group for <c>vigil.decisions.v1</c>.</summary>
    [Required]
    public string DecisionsConsumerGroup { get; set; } = "vigil-orchestrator-decisions";

    /// <summary>Prometheus HTTP API base, used by the executor's verification step.</summary>
    [Required]
    public Uri PrometheusUrl { get; set; } = new("http://localhost:9090");

    /// <summary>Cluster adapter for the executor: "docker" (lite, via the socket proxy) or "none" (rejects every action).</summary>
    [Required]
    public string ExecutorAdapter { get; set; } = "none";

    /// <summary>Docker Engine API through the allow-listing socket proxy (never the raw socket).</summary>
    public Uri DockerProxyUrl { get; set; } = new("http://docker-proxy:2375");

    [Required]
    public string DockerApiVersion { get; set; } = "1.44";

    /// <summary>Lite profile: "namespace/deployment" → container name. Only listed targets can be touched.</summary>
    public Dictionary<string, string> LiteTargets { get; set; } = new(StringComparer.Ordinal) { ["shopflow/shopflow"] = "vigil-shopflow-1" };

    /// <summary>Overrides every check's window (tests/demos); 0 = use the proposal's window.</summary>
    [Range(0, 3600)]
    public int VerificationWindowOverrideSeconds { get; set; }

    // ------------------------------------------------------------------ Phase 5: DLQ skill

    /// <summary>A2A JSON-RPC endpoint of dlq-agent.</summary>
    [Required]
    public Uri DlqAgentUrl { get; set; } = new("http://localhost:8002/a2a");

    /// <summary>Schema registry (Apicurio) base URL: the executor re-validates every replay against the consumer schema.</summary>
    [Required]
    public Uri ApicurioUrl { get; set; } = new("http://localhost:8081");

    /// <summary>Registry group holding consumer schemas; the artifact id is the target topic.</summary>
    [Required]
    public string DlqSchemaGroup { get; set; } = "shopflow";

    /// <summary>
    /// Watched dead-letter topics → the only topic each may be replayed to. Replays never follow a
    /// message's own x-original-topic header (untrusted data).
    /// </summary>
    public Dictionary<string, string> DlqTopics { get; set; } = new(StringComparer.Ordinal) { ["shopflow.orders.dlq"] = "shopflow.orders.v1" };

    public bool DlqWatcherEnabled { get; set; } = true;

    [Range(1, 3600)]
    public int DlqWatchIntervalSeconds { get; set; } = 10;

    /// <summary>New DLQ messages are claimed this long after the watcher first saw them, so a burst becomes one incident.</summary>
    [Range(0, 3600)]
    public int DlqSettleSeconds { get; set; } = 20;

    /// <summary>"latest": messages already in a DLQ when it is first watched are not triaged; "earliest": they are.</summary>
    [RegularExpression("^(latest|earliest)$")]
    public string DlqStartFrom { get; set; } = "latest";

    [Range(1, 50)]
    public int DlqSampleSize { get; set; } = 50;

    /// <summary>Most messages one incident covers and one replay_dlq may touch (bounded batch, CLAUDE.md §7.1).</summary>
    [Range(1, 10_000)]
    public int MaxReplayMessages { get; set; } = 1000;

    [Range(1, 1000)]
    public int ReplayBatchSize { get; set; } = 100;

    /// <summary>Pause between replay batches (the "backoff" of retry_with_backoff; also spares the consumer).</summary>
    [Range(0, 60_000)]
    public int ReplayBatchPauseMs { get; set; } = 250;
}
