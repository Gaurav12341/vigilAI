using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using A2A;
using Vigil.Contracts;
using Vigil.DlqAgent.Triage;

namespace Vigil.DlqAgent.A2A;

/// <summary>
/// A2A server side of the DLQ skill (A2A .NET SDK, preview; this file and <c>Program.cs</c> are the
/// only places that touch SDK types). Input: one data part holding a <see cref="DlqTriageRequest"/>.
/// Output, as artifacts: every step as <c>step-NNNN</c> (an <see cref="AgentStep"/>) and one
/// <see cref="DlqFix"/> per cluster as <c>fix-N</c>, then the task completes. The orchestrator sends
/// with ReturnImmediately, so the SDK runs this handler detached from the HTTP request and the
/// orchestrator polls tasks/get (or finds the task again by contextId after a restart).
/// </summary>
public sealed partial class DlqAgentHandler(DlqTriage triage, BundleValidator contracts, ILogger<DlqAgentHandler> logger) : IAgentHandler
{
    public async Task ExecuteAsync(RequestContext context, AgentEventQueue eventQueue, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        var ct = cancellationToken;
        var updater = new TaskUpdater(eventQueue, context.TaskId, context.ContextId);
        await updater.SubmitAsync(cancellationToken: ct);

        var request = ParseRequest(context.Message, out var problem);
        if (request is null)
        {
            await updater.RejectAsync(Text(context.ContextId, problem!), cancellationToken: ct);
            return;
        }

        await updater.StartWorkAsync(cancellationToken: ct);
        var usage = new TriageUsage();
        var sink = new ArtifactStepSink(updater, request.IncidentId, usage, contracts);
        using var activity = DlqAgentTelemetry.Source.StartActivity("invoke_agent dlq-agent");
        activity?.SetTag("gen_ai.operation.name", "invoke_agent");
        activity?.SetTag("gen_ai.agent.name", "dlq-agent");
        activity?.SetTag("gen_ai.conversation.id", context.ContextId);
        activity?.SetTag("vigil.incident.id", request.IncidentId);
        activity?.SetTag("messaging.destination.name", request.DlqTopic);

        IReadOnlyList<DlqFix> fixes;
        try
        {
            fixes = await triage.RunAsync(request, sink, usage, ct);
        }
        catch (TriageFailedException ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            LogFailed(request.IncidentId, ex.Message);
            await updater.FailAsync(Text(context.ContextId, ex.Message), cancellationToken: ct);
            return;
        }

        activity?.SetTag("gen_ai.usage.total_tokens", usage.LlmTokens);
        activity?.SetTag("vigil.dlq.clusters", fixes.Count);
        foreach (var fix in fixes)
        {
            await updater.AddArtifactAsync([Part.FromData(contracts.ToElement(fix))], fix.FixId, "DlqFix", metadata: sink.Metadata(), cancellationToken: ct);
        }

        await updater.CompleteAsync(Text(context.ContextId, string.Create(CultureInfo.InvariantCulture,
            $"{fixes.Count} cluster(s) triaged; {fixes.Count(f => f.FixType is DlqFixFixType.JsonTransform or DlqFixFixType.RetryWithBackoff)} replayable fix(es).")), cancellationToken: ct);
    }

    public async Task CancelAsync(RequestContext context, AgentEventQueue eventQueue, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        await new TaskUpdater(eventQueue, context.TaskId, context.ContextId).CancelAsync(cancellationToken: cancellationToken);
    }

    private DlqTriageRequest? ParseRequest(Message? message, out string? problem)
    {
        var data = message?.Parts?.Where(p => p.ContentCase == PartContentCase.Data).Select(p => p.Data).ToList() ?? [];
        if (data.Count != 1 || data[0] is not { } element)
        {
            problem = "expected exactly one data part holding a DlqTriageRequest";
            return null;
        }

        var request = contracts.TryParse<DlqTriageRequest>(NormalizeNumbers(element.GetRawText()), out var errors);
        problem = request is null ? "invalid DlqTriageRequest: " + string.Join("; ", errors) : null;
        return request;
    }

    /// <summary>A2A data parts may carry whole numbers as doubles (50.0); turn them back into integers.</summary>
    internal static string NormalizeNumbers(string json)
    {
        var node = JsonNode.Parse(json);
        Walk(node);
        return node?.ToJsonString() ?? "null";

        static void Walk(JsonNode? n)
        {
            switch (n)
            {
                case JsonObject o:
                    foreach (var key in o.Select(kv => kv.Key).ToList())
                    {
                        if (o[key] is JsonValue v && v.GetValueKind() == JsonValueKind.Number && v.TryGetValue<double>(out var d) && d == Math.Floor(d) && Math.Abs(d) < 1e15)
                        {
                            o[key] = JsonValue.Create((long)d);
                        }
                        else
                        {
                            Walk(o[key]);
                        }
                    }

                    break;
                case JsonArray a:
                    foreach (var item in a)
                    {
                        Walk(item);
                    }

                    break;
            }
        }
    }

    private static Message Text(string contextId, string text) => new()
    {
        Role = Role.Agent,
        MessageId = Guid.NewGuid().ToString("N"),
        ContextId = contextId,
        Parts = [Part.FromText(text)],
    };

    [LoggerMessage(Level = LogLevel.Warning, Message = "DLQ triage for incident {IncidentId} failed: {Reason}")]
    private partial void LogFailed(string incidentId, string reason);

    /// <summary>Publishes each step as an artifact <c>step-NNNN</c> with cumulative usage metadata (like rca-agent).</summary>
    private sealed class ArtifactStepSink(TaskUpdater updater, string incidentId, TriageUsage usage, BundleValidator contracts) : IStepSink
    {
        private int _count;

        public async Task EmitAsync(AgentStepKind kind, string summary, CancellationToken ct)
        {
            var stepId = string.Create(CultureInfo.InvariantCulture, $"step-{++_count:0000}");
            var step = new AgentStep
            {
                IncidentId = incidentId,
                StepId = stepId,
                Agent = AgentStepAgent.DlqAgent,
                Kind = kind,
                Summary = summary.Length > 4000 ? summary[..3999] + "…" : summary,
                TraceId = DlqAgentTelemetry.CurrentTraceId(),
            };
            await updater.AddArtifactAsync([Part.FromData(contracts.ToElement(step))], stepId, "AgentStep", metadata: Metadata(), cancellationToken: ct);
        }

        public Dictionary<string, JsonElement> Metadata() => new(StringComparer.Ordinal)
        {
            ["llmTokens"] = JsonSerializer.SerializeToElement(usage.LlmTokens),
            ["llmCalls"] = JsonSerializer.SerializeToElement(usage.LlmCalls),
            ["toolCalls"] = JsonSerializer.SerializeToElement(usage.ToolCalls),
            ["model"] = JsonSerializer.SerializeToElement(usage.Model),
        };
    }
}
