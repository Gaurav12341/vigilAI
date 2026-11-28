namespace Vigil.Orchestrator.Messaging;

/// <summary>Kafka topics and CloudEvents types (contracts/README.md).</summary>
public static class Topics
{
    public const string Signals = "vigil.signals.v1";
    public const string Incidents = "vigil.incidents.v1";
    public const string AgentSteps = "vigil.agent-steps.v1";
    public const string Proposals = "vigil.proposals.v1";
    public const string Decisions = "vigil.decisions.v1";
    public const string Actions = "vigil.actions.v1";

    public const string SignalType = "dev.vigil.signal.v1";
    public const string IncidentStateChangedType = "dev.vigil.incident-state-changed.v1";
    public const string AgentStepType = "dev.vigil.agent-step.v1";
    public const string ProposalType = "dev.vigil.remediation-proposal.v1";
    public const string DecisionType = "dev.vigil.approval-decision.v1";
    public const string ActionResultType = "dev.vigil.action-result.v1";

    /// <summary>CloudEvents <c>source</c> attribute for everything the orchestrator emits.</summary>
    public const string Source = "/vigil/orchestrator";
}

/// <summary>Kafka header names for CloudEvents binary content mode (Kafka protocol binding).</summary>
public static class CeHeaders
{
    public const string SpecVersion = "ce_specversion";
    public const string Id = "ce_id";
    public const string Source = "ce_source";
    public const string Type = "ce_type";
    public const string Time = "ce_time";
    public const string Subject = "ce_subject";
    public const string ContentType = "content-type";
    public const string TraceParent = "traceparent";
}

/// <summary>An event to write to the outbox in the caller's transaction.</summary>
public sealed record OutboxMessage(string EventId, string Topic, string Key, string CeType, string? Subject, string Payload, string? TraceParent);
