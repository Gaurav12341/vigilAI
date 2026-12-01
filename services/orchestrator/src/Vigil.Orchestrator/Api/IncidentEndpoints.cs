using System.Text.Json;
using Vigil.Contracts;
using Vigil.Orchestrator.Persistence;

namespace Vigil.Orchestrator.Api;

/// <summary>Read API over incidents (used by the demo scripts now and the console BFF later).</summary>
public static class IncidentEndpoints
{
    public static IEndpointRouteBuilder MapIncidentEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapGet("/incidents", async (IncidentStore store, int? limit, CancellationToken ct) =>
        {
            var list = await store.ListIncidentsAsync(Math.Clamp(limit ?? 50, 1, 500), ct);
            return Results.Ok(list.Select(Summary));
        });

        app.MapGet("/incidents/{id}", async (string id, IncidentStore store, RemediationStore remediation, DlqStore dlq, CancellationToken ct) =>
        {
            var incident = await store.GetIncidentAsync(id, ct);
            if (incident is null)
            {
                return Results.NotFound();
            }

            var steps = await store.ListStepsAsync(id, ct);
            var transitions = await store.ListTransitionsAsync(id, ct);
            var task = await store.GetAgentTaskAsync(id, "investigate", ct);
            var proposal = await remediation.GetProposalForIncidentAsync(id, ct);
            var decision = proposal is null ? null : await remediation.GetDecisionAsync(proposal.ProposalId, ct);
            var run = proposal is null ? null : await remediation.GetActionRunAsync(proposal.ProposalId, ct);
            return Results.Ok(new
            {
                incident = Summary(incident),
                alert = new { name = incident.Kind, labels = incident.Labels, annotations = incident.Annotations, firstSeen = incident.FirstSeen },
                traceId = incident.TraceParent?.Split('-') is { Length: 4 } tp ? tp[1] : null,
                diagnosis = incident.DiagnosisJson is null ? (JsonElement?)null : JsonDocument.Parse(incident.DiagnosisJson).RootElement,
                escalationReason = incident.EscalationReason,
                agentTask = task is null ? null : new { task.Agent, task.TaskId, task.ContextId, task.State, reattachCount = task.AttachCount },
                proposal = proposal is null ? (JsonElement?)null : JsonDocument.Parse(proposal.Payload).RootElement,
                decision = decision is null ? null : new { decision = IncidentStore.Wire(decision.Decision), by = decision.By, reason = decision.Reason, at = decision.At },
                action = run is null ? null : new
                {
                    phase = run.Phase,
                    appliedAt = run.AppliedAt,
                    result = run.ResultJson is null ? (JsonElement?)null : JsonDocument.Parse(run.ResultJson).RootElement,
                },
                dlq = incident.Skill == Skill.Dlq ? await DlqDetailAsync(incident, proposal, dlq, ct) : null,
                transitions,
                steps,
                audit = await remediation.ListAuditAsync(id, ct),
            });
        });

        // Operator hand-off: a Proposed or AwaitingApproval incident goes to a human (Escalated).
        // Approve/reject go through vigil.decisions.v1 (console), not this API.
        app.MapPost("/incidents/{id}/escalate", async (string id, EscalateRequest? body, IncidentStore store, CancellationToken ct) =>
        {
            var reason = string.IsNullOrWhiteSpace(body?.Reason) ? "handed to a human by an operator" : body.Reason.Trim();
            if (reason.Length > 500)
            {
                return Results.BadRequest(new { error = "reason must be at most 500 characters" });
            }

            if (await store.GetIncidentAsync(id, ct) is null)
            {
                return Results.NotFound();
            }

            var outcome = await store.TransitionAsync(id, Escalatable, IncidentState.Escalated, reason, ct, escalationReason: reason);
            return outcome == TransitionOutcome.NotAllowed
                ? Results.Conflict(new { error = "only a Proposed or AwaitingApproval incident can be escalated" })
                : Results.Ok(new { incidentId = id, state = "Escalated", outcome = outcome.ToString() });
        });

        return app;
    }

    /// <summary>DLQ incidents: claimed offsets, the agent's fixes and the replay ledger counts.</summary>
    private static async Task<object> DlqDetailAsync(IncidentRecord incident, ProposalRecord? proposal, DlqStore dlq, CancellationToken ct)
    {
        var claims = await dlq.ClaimsAsync(incident.SignalId, ct);
        var fixes = await dlq.FixesAsync(incident.IncidentId, ct);
        var ledger = proposal is null ? null : await dlq.SummaryAsync(proposal.ProposalId, ct);
        return new
        {
            topic = incident.Kind,
            ranges = string.Join(",", claims),
            messages = claims.Sum(c => c.Count),
            fixes,
            ledger = ledger?.Select(kv => new { disposition = kv.Key.Disposition, status = kv.Key.Status, count = kv.Value }),
        };
    }

    private static readonly IReadOnlySet<IncidentState> Escalatable = new HashSet<IncidentState> { IncidentState.Proposed, IncidentState.AwaitingApproval };

    private static object Summary(IncidentRecord i) => new
    {
        incidentId = i.IncidentId,
        skill = IncidentStore.Wire(i.Skill),
        state = IncidentStore.Wire(i.State),
        alert = i.Kind,
        fingerprint = i.Fingerprint,
        signalCount = i.SignalCount,
        stepsUsed = i.StepsUsed,
        llmTokensUsed = i.LlmTokensUsed,
        createdAt = i.CreatedAt,
        updatedAt = i.UpdatedAt,
    };
}

public sealed record EscalateRequest(string? Reason);
