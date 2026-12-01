namespace Vigil.Orchestrator.Workflow;

// Messages between workflow executors. They are serialized into Agent Framework checkpoints,
// so they carry ids only; the state itself lives in Postgres (IncidentStore).

/// <summary>Workflow input: start (or continue) the incident.</summary>
public sealed record IncidentStarted(string IncidentId);

/// <summary>Triage routed the incident to an agent.</summary>
public sealed record InvestigationRequested(string IncidentId, string Agent);

/// <summary>The agent finished with a schema-valid result: a Diagnosis (rca) or a JSON array of DlqFix (dlq).</summary>
public sealed record InvestigationFinished(string IncidentId, string Agent, string ResultJson);

/// <summary>Workflow output: where the incident ended up in this run.</summary>
public sealed record IncidentOutcome(string IncidentId, string State, string? Reason);

/// <summary>Request sent to the approval <c>RequestPort</c>: the workflow halts until a decision exists.</summary>
public sealed record ApprovalRequested(string IncidentId, string ProposalId);

/// <summary>Response to <see cref="ApprovalRequested"/>, built from the decision recorded in Postgres.</summary>
public sealed record ApprovalResolved(string IncidentId, string ProposalId, bool Approved, string By, string Reason);
