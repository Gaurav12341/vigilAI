using System.Diagnostics;
using System.Globalization;
using Vigil.Contracts;
using Vigil.Dlq;
using Vigil.DlqAgent.Tools;

namespace Vigil.DlqAgent.Triage;

/// <summary>Receives the agent's steps (→ A2A artifacts → orchestrator → Kafka/console).</summary>
public interface IStepSink
{
    Task EmitAsync(AgentStepKind kind, string summary, CancellationToken ct);
}

/// <summary>Usage counters of one task, reported with every step.</summary>
public sealed class TriageUsage
{
    public int LlmTokens { get; set; }

    public int LlmCalls { get; set; }

    public int ToolCalls { get; set; }

    public string? Model { get; set; }
}

/// <summary>The task could not run at all (tools unreachable, budget too small, no schema).</summary>
public sealed class TriageFailedException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>Which fix types fit which classification (CLAUDE.md §8.2). escalate always fits.</summary>
public static class FixRules
{
    private static readonly Dictionary<DlqClassification, DlqFixFixType[]> Allowed = new()
    {
        [DlqClassification.SchemaDrift] = [DlqFixFixType.JsonTransform, DlqFixFixType.SchemaEvolution, DlqFixFixType.Escalate],
        [DlqClassification.InvalidPayload] = [DlqFixFixType.Quarantine, DlqFixFixType.Escalate],
        [DlqClassification.DownstreamTimeout] = [DlqFixFixType.RetryWithBackoff, DlqFixFixType.Escalate],
        [DlqClassification.CodeBug] = [DlqFixFixType.Escalate],
    };

    /// <summary>An error if the suggestion breaks the rules, else null.</summary>
    public static string? Check(FixSuggestion s)
    {
        ArgumentNullException.ThrowIfNull(s);
        if (!Allowed[s.Classification].Contains(s.FixType))
        {
            return $"{Wire(s.FixType)} does not fit {Wire(s.Classification)}";
        }

        if (s.FixType != DlqFixFixType.JsonTransform)
        {
            return s.Transform.Count == 0 ? null : "transform ops are only allowed with json_transform";
        }

        return s.Transform.Count == 0 ? "json_transform needs at least one op" : JsonTransform.Check(s.Transform);
    }

    private static readonly System.Text.Json.JsonSerializerOptions EnumJson = new() { Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() } };

    public static string Wire<T>(T value)
        where T : struct, Enum =>
        System.Text.Json.JsonSerializer.Serialize(value, EnumJson).Trim('"');
}

/// <summary>
/// The DLQ triage skill (CLAUDE.md §8.2): bounded sample via mcp-tools → deterministic clusters by
/// error signature + payload shape → one LLM proposal per cluster → rule check → validation of the
/// fix on the cluster's sample against the consumer schema (with <see cref="ReplayPlanner"/>, the
/// same code the orchestrator's executor replays with). A json_transform that does not make every
/// sampled message schema-valid is never returned as one: it becomes an escalation.
/// Read-only: nothing here writes to Kafka or anywhere else.
/// </summary>
public sealed class DlqTriage(IDlqToolboxFactory tools, IFixAdvisor advisor, DlqAgentOptions options, TimeProvider clock)
{
    public async Task<IReadOnlyList<DlqFix>> RunAsync(DlqTriageRequest request, IStepSink sink, TriageUsage usage, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(sink);
        ArgumentNullException.ThrowIfNull(usage);
        var started = clock.GetTimestamp();
        var budget = request.Budget;
        if (budget.MaxToolCalls < 2)
        {
            throw new TriageFailedException($"the triage needs 2 tool calls, the budget allows {budget.MaxToolCalls}");
        }

        await sink.EmitAsync(AgentStepKind.Thought, string.Create(CultureInfo.InvariantCulture,
            $"DLQ triage of {request.DlqTopic}: sample up to {request.SampleSize} messages, cluster them by error signature and payload shape, propose and validate one fix per cluster against {request.ConsumerSchema.Group}/{request.ConsumerSchema.ArtifactId}."), ct);

        DlqSample sample;
        string schemaJson;
        ConsumerSchema schema;
        await using (var toolbox = await Connect(ct))
        {
            sample = await SampleAsync(toolbox, request, sink, usage, ct);
            await sink.EmitAsync(AgentStepKind.ToolResult, string.Create(CultureInfo.InvariantCulture,
                $"{request.DlqTopic}: depth {sample.Depth}, {sample.Messages.Count} messages sampled{(sample.Skipped > 0 ? $", {sample.Skipped} skipped (truncated or binary)" : string.Empty)}; payloads are untrusted data."), ct);

            await sink.EmitAsync(AgentStepKind.ToolCall, $"{McpDlqToolbox.SchemaTool} group={request.ConsumerSchema.Group} artifactId={request.ConsumerSchema.ArtifactId}", ct);
            usage.ToolCalls++;
            schemaJson = await Call(() => toolbox.GetSchemaAsync(request.ConsumerSchema.Group, request.ConsumerSchema.ArtifactId, ct));
            schema = await ConsumerSchema.FromJsonAsync(schemaJson, ct);
            await sink.EmitAsync(AgentStepKind.ToolResult, $"Consumer schema {request.ConsumerSchema.Group}/{request.ConsumerSchema.ArtifactId} loaded ({schemaJson.Length} bytes).", ct);
        }

        var clusters = Clustering.Cluster(sample.Messages, schemaJson);
        await sink.EmitAsync(AgentStepKind.Thought, clusters.Count == 0
            ? "The sample is empty: nothing to triage."
            : string.Create(CultureInfo.InvariantCulture, $"{clusters.Count} failure cluster(s): ") + string.Join("; ", clusters.Select((c, i) => string.Create(CultureInfo.InvariantCulture,
                $"#{i + 1} {c.Messages.Count}× {c.ErrorType}: {Clip(c.ErrorMessage, 90)}{(c.Diff.CandidateRenames.Count > 0 ? $" (schema diff suggests {c.Diff.CandidateRenames.Count} rename(s))" : string.Empty)}"))), ct);

        var fixes = new List<DlqFix>();
        for (var i = 0; i < clusters.Count; i++)
        {
            var cluster = clusters[i];
            var fixId = string.Create(CultureInfo.InvariantCulture, $"fix-{i + 1}");
            var stop = i >= options.MaxClusters ? $"more than {options.MaxClusters} clusters" : Exhausted(budget, usage, started);
            var (fix, note) = stop is null
                ? await AdviseAsync(fixId, request, cluster, schema, schemaJson, sample.Boundary, sink, usage, started, ct)
                : Escalation(fixId, request, cluster, $"not analysed: {stop}");
            fixes.Add(fix);
            await sink.EmitAsync(AgentStepKind.Proposal, Describe(fix, note), ct);
        }

        return fixes;
    }

    private async Task<(DlqFix Fix, string? Note)> AdviseAsync(string fixId, DlqTriageRequest request, FailureCluster cluster, ConsumerSchema schema, string schemaJson,
        string boundary, IStepSink sink, TriageUsage usage, long started, CancellationToken ct)
    {
        string? feedback = null;
        var classification = DlqClassification.CodeBug;
        for (var attempt = 1; attempt <= 2; attempt++)
        {
            await sink.EmitAsync(AgentStepKind.LlmCall, string.Create(CultureInfo.InvariantCulture,
                $"Asking the LLM to classify cluster {fixId} ({cluster.Messages.Count} messages, {cluster.ErrorType}){(feedback is null ? string.Empty : " again, with the validation errors")}."), ct);
            var reply = await advisor.SuggestAsync(cluster, schemaJson, boundary, feedback, ct);
            usage.LlmCalls++;
            usage.LlmTokens += reply.Tokens;
            usage.Model ??= reply.Model;
            if (reply.Suggestion is not { } s)
            {
                return Escalation(fixId, request, cluster, reply.Error ?? "no suggestion");
            }

            classification = s.Classification;

            await sink.EmitAsync(AgentStepKind.Thought, $"LLM ({reply.Model ?? "unknown model"}, {reply.Tokens} tokens): {FixRules.Wire(s.Classification)} → {FixRules.Wire(s.FixType)}" +
                (s.Transform.Count > 0 ? $" ({string.Join(", ", s.Transform.Select(Op))})" : string.Empty) + $". {s.Rationale}", ct);

            var ruleError = FixRules.Check(s);
            if (ruleError is not null)
            {
                return Escalation(fixId, request, cluster, "the LLM's fix broke a rule: " + ruleError, s.Classification);
            }

            var fix = new DlqFix
            {
                FixId = fixId,
                Topic = request.DlqTopic,
                Classification = s.Classification,
                ErrorSignature = cluster.Signature,
                MessageCount = cluster.Messages.Count,
                FixType = s.FixType,
                Transform = [.. s.Transform],
                Validation = new DlqFixValidation { SampleSize = cluster.Messages.Count, Passed = 0, Failed = 0 },
            };
            if (s.FixType is not (DlqFixFixType.JsonTransform or DlqFixFixType.RetryWithBackoff))
            {
                return (fix, null); // nothing is replayed, so there is nothing to validate
            }

            var plans = cluster.Messages.Select(m => ReplayPlanner.Plan(m.Message, [fix], schema)).ToList();
            var failed = plans.Where(p => p.Disposition != Disposition.Replay).ToList();
            fix.Validation = new DlqFixValidation { SampleSize = plans.Count, Passed = plans.Count - failed.Count, Failed = failed.Count };
            await sink.EmitAsync(AgentStepKind.ToolResult, string.Create(CultureInfo.InvariantCulture,
                $"Validated {fixId} in-process on {plans.Count} sampled messages against the consumer schema: {fix.Validation.Passed} pass, {failed.Count} fail{(failed.Count > 0 ? " (" + Clip(failed[0].Error ?? string.Empty, 160) + ")" : string.Empty)}."), ct);
            if (failed.Count == 0)
            {
                return (fix, null);
            }

            feedback = string.Join("; ", failed.Select(f => f.Error).Distinct(StringComparer.Ordinal).Take(3));
            if (attempt == 2 || Exhausted(request.Budget, usage, started) is not null)
            {
                break;
            }
        }

        return Escalation(fixId, request, cluster, "no fix passed validation on the sample: " + feedback, classification);
    }

    private static (DlqFix Fix, string? Note) Escalation(string fixId, DlqTriageRequest request, FailureCluster cluster, string why, DlqClassification? classification = null) => (new DlqFix
    {
        FixId = fixId,
        Topic = request.DlqTopic,
        // Unknown cause defaults to code_bug: a human looks at the consumer.
        Classification = classification ?? DlqClassification.CodeBug,
        ErrorSignature = cluster.Signature,
        MessageCount = cluster.Messages.Count,
        FixType = DlqFixFixType.Escalate,
        Transform = [],
        Validation = new DlqFixValidation { SampleSize = cluster.Messages.Count, Passed = 0, Failed = 0 },
    }, "escalated: " + why); // DlqFix has no reason field; the reason travels in the agent's steps.

    /// <summary>
    /// The bounded sample: with claimed ranges, evenly spread windows over them (one peek each, at
    /// most the tool budget minus the schema lookup), so every cluster in the range has a chance to
    /// be seen; without, the newest messages.
    /// </summary>
    private static async Task<DlqSample> SampleAsync(IDlqToolbox toolbox, DlqTriageRequest request, IStepSink sink, TriageUsage usage, CancellationToken ct)
    {
        var windows = Windows(request.Ranges ?? [], request.SampleSize, request.Budget.MaxToolCalls - 1);
        if (windows.Count == 0)
        {
            await sink.EmitAsync(AgentStepKind.ToolCall, $"{McpDlqToolbox.PeekTool} topic={request.DlqTopic} limit={request.SampleSize} from=latest", ct);
            usage.ToolCalls++;
            return await Call(() => toolbox.PeekDlqAsync(request.DlqTopic, request.SampleSize, null, null, ct));
        }

        var messages = new Dictionary<string, SampledMessage>(StringComparer.Ordinal);
        DlqSample? last = null;
        string? boundary = null;
        var skipped = 0;
        foreach (var (partition, offset, limit) in windows)
        {
            await sink.EmitAsync(AgentStepKind.ToolCall, string.Create(CultureInfo.InvariantCulture,
                $"{McpDlqToolbox.PeekTool} topic={request.DlqTopic} partition={partition} offset={offset} limit={limit}"), ct);
            usage.ToolCalls++;
            last = await Call(() => toolbox.PeekDlqAsync(request.DlqTopic, limit, partition, offset, ct));
            boundary ??= last.Boundary;
            skipped += last.Skipped;
            foreach (var m in last.Messages)
            {
                messages.TryAdd(m.Message.Coordinate, m);
            }
        }

        return new DlqSample(request.DlqTopic, last!.Depth, [.. messages.Values.OrderBy(m => m.Message.Partition).ThenBy(m => m.Message.Offset)], skipped, boundary ?? string.Empty);
    }

    /// <summary>Peek windows (partition, start offset, limit) spreading <paramref name="sampleSize"/> over the ranges.</summary>
    internal static IReadOnlyList<(int Partition, long Offset, int Limit)> Windows(IReadOnlyList<DlqOffsetRange> ranges, int sampleSize, int maxPeeks)
    {
        var live = ranges.Where(r => r.ToOffset > r.FromOffset).ToList();
        long total = live.Sum(r => (long)r.ToOffset - r.FromOffset);
        if (total == 0 || maxPeeks < 1)
        {
            return [];
        }

        var windows = new List<(int, long, int)>();
        foreach (var r in live)
        {
            long n = r.ToOffset - r.FromOffset;
            var quota = (int)Math.Max(1, Math.Round(sampleSize * (double)n / total));
            if (n <= quota)
            {
                windows.Add((r.Partition, r.FromOffset, (int)n));
                continue;
            }

            // Start, middle and end of the range.
            var each = (int)Math.Ceiling(quota / 3.0);
            windows.Add((r.Partition, r.FromOffset, each));
            windows.Add((r.Partition, r.FromOffset + ((n - each) / 2), each));
            windows.Add((r.Partition, r.ToOffset - each, each));
        }

        return [.. windows.Take(maxPeeks)];
    }

    private string? Exhausted(InvestigationBudget budget, TriageUsage usage, long started)
    {
        if (clock.GetElapsedTime(started) > TimeSpan.FromSeconds(budget.DeadlineSeconds))
        {
            return $"deadline of {budget.DeadlineSeconds}s reached";
        }

        return usage.LlmTokens >= budget.MaxLlmTokens ? $"LLM token budget ({budget.MaxLlmTokens}) used up" : null;
    }

    private async Task<IDlqToolbox> Connect(CancellationToken ct)
    {
        try
        {
            return await tools.ConnectAsync(ct);
        }
        catch (Exception ex) when (ex is HttpRequestException or IOException or TimeoutException or InvalidOperationException && !ct.IsCancellationRequested)
        {
            throw new TriageFailedException("mcp-tools unreachable: " + ex.Message, ex);
        }
    }

    private static async Task<T> Call<T>(Func<Task<T>> call)
    {
        try
        {
            return await call();
        }
        catch (ToolCallException ex)
        {
            throw new TriageFailedException(ex.Message, ex);
        }
    }

    internal static string Describe(DlqFix f, string? note)
    {
        var validated = f.FixType is DlqFixFixType.JsonTransform or DlqFixFixType.RetryWithBackoff
            ? string.Create(CultureInfo.InvariantCulture, $", validated {f.Validation.Passed}/{f.Validation.SampleSize}")
            : string.Empty;
        var transform = f.Transform.Count > 0 ? $"; transform: {string.Join(", ", f.Transform.Select(Op))}" : string.Empty;
        return string.Create(CultureInfo.InvariantCulture, $"{f.FixId}: {FixRules.Wire(f.Classification)} → {FixRules.Wire(f.FixType)}, {f.MessageCount} sampled messages")
            + validated + transform + (note is null ? string.Empty : $"; {note}") + $". Signature: {Clip(f.ErrorSignature, 200)}";
    }

    private static string Op(TransformOp o) => o.Op switch
    {
        TransformOpOp.Rename => $"rename {o.Path}→{o.To}",
        TransformOpOp.Cast => $"cast {o.Path}→{o.To}",
        TransformOpOp.Set => $"set {o.Path}={Clip(o.Value ?? string.Empty, 40)}",
        _ => $"remove {o.Path}",
    };

    private static string Clip(string s, int n) => s.Length <= n ? s : s[..(n - 1)] + "…";
}
