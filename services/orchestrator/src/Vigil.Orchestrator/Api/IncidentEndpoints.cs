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

        app.MapGet("/incidents/{id}", async (string id, IncidentStore store, CancellationToken ct) =>
        {
            var incident = await store.GetIncidentAsync(id, ct);
            if (incident is null)
            {
                return Results.NotFound();
            }

            var steps = await store.ListStepsAsync(id, ct);
            var transitions = await store.ListTransitionsAsync(id, ct);
            var task = await store.GetAgentTaskAsync(id, "investigate", ct);
            return Results.Ok(new
            {
                incident = Summary(incident),
                alert = new { name = incident.Kind, labels = incident.Labels, annotations = incident.Annotations, firstSeen = incident.FirstSeen },
                traceId = incident.TraceParent?.Split('-') is { Length: 4 } tp ? tp[1] : null,
                diagnosis = incident.DiagnosisJson is null ? (JsonElement?)null : JsonDocument.Parse(incident.DiagnosisJson).RootElement,
                escalationReason = incident.EscalationReason,
                agentTask = task is null ? null : new { task.Agent, task.TaskId, task.ContextId, task.State, reattachCount = task.AttachCount },
                transitions,
                steps,
            });
        });

        // Operator hand-off: a Proposed incident goes to a human (Escalated). Phase 4 adds
        // approve/reject on the same transition path; in-flight incidents can't be escalated here.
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

            var outcome = await store.TransitionAsync(id, new HashSet<IncidentState> { IncidentState.Proposed }, IncidentState.Escalated, reason, ct, escalationReason: reason);
            return outcome == TransitionOutcome.NotAllowed
                ? Results.Conflict(new { error = "only a Proposed incident can be escalated" })
                : Results.Ok(new { incidentId = id, state = "Escalated", outcome = outcome.ToString() });
        });

        return app;
    }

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
