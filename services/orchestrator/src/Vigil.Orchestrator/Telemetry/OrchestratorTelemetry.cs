using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Vigil.Orchestrator.Telemetry;

/// <summary>ActivitySource, meter and W3C trace-context helpers for the orchestrator.</summary>
public static class OrchestratorTelemetry
{
    public const string Name = "Vigil.Orchestrator";

    public static readonly ActivitySource Source = new(Name);

    public static readonly Meter Meter = new(Name);

    public static readonly Counter<long> SignalsAccepted = Meter.CreateCounter<long>("vigil.orchestrator.signals.accepted", description: "Alert occurrences accepted as new signals");

    public static readonly Counter<long> SignalsDeduplicated = Meter.CreateCounter<long>("vigil.orchestrator.signals.deduplicated", description: "Alert occurrences dropped as duplicates");

    public static readonly Counter<long> Transitions = Meter.CreateCounter<long>("vigil.orchestrator.incident.transitions", description: "Incident state transitions");

    public static readonly Counter<long> AgentTaskAttaches = Meter.CreateCounter<long>("vigil.orchestrator.agent_task.attaches", description: "A2A task re-attaches after a restart");

    /// <summary>The current activity as a W3C <c>traceparent</c>, or null.</summary>
    public static string? CurrentTraceParent() => Activity.Current is { } a ? TraceParentOf(a) : null;

    public static string TraceParentOf(Activity a) =>
        $"00-{a.TraceId.ToHexString()}-{a.SpanId.ToHexString()}-{((a.ActivityTraceFlags & ActivityTraceFlags.Recorded) != 0 ? "01" : "00")}";

    public static ActivityContext ParentFrom(string? traceParent) =>
        traceParent is not null && ActivityContext.TryParse(traceParent, null, isRemote: true, out var ctx) ? ctx : default;

    /// <summary>32-hex trace id of the current activity (AgentStep.traceId), or zeros.</summary>
    public static string CurrentTraceId() => Activity.Current?.TraceId.ToHexString() ?? new string('0', 32);
}
