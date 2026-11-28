namespace Vigil.Orchestrator.Workflow;

// Messages between workflow executors. They are serialized into Agent Framework checkpoints,
// so they carry ids only; the state itself lives in Postgres (IncidentStore).

/// <summary>Workflow input: start (or continue) the incident.</summary>
public sealed record IncidentStarted(string IncidentId);

/// <summary>Triage routed the incident to an agent.</summary>
public sealed record InvestigationRequested(string IncidentId, string Agent);

/// <summary>The agent finished with a schema-valid result.</summary>
public sealed record InvestigationFinished(string IncidentId, string Agent, string DiagnosisJson);

/// <summary>Workflow output: where the incident ended up in this run.</summary>
public sealed record IncidentOutcome(string IncidentId, string State, string? Reason);
