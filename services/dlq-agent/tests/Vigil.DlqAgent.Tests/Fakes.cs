using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.AI;
using Vigil.Contracts;
using Vigil.Dlq;
using Vigil.Dlq.Tests;
using Vigil.DlqAgent.Tools;
using Vigil.DlqAgent.Triage;

namespace Vigil.DlqAgent.Tests;

/// <summary>Serves a fixed DLQ sample and the real shopflow consumer schema.</summary>
public sealed class FakeToolbox(IReadOnlyList<DlqMessage> messages, IReadOnlyList<string>? injectionFlagged = null) : IDlqToolbox, IDlqToolboxFactory
{
    public const string Boundary = "b0und4ry";

    public ConcurrentBag<string> Calls { get; } = [];

    public Task<IDlqToolbox> ConnectAsync(CancellationToken ct) => Task.FromResult<IDlqToolbox>(this);

    public Task<DlqSample> PeekDlqAsync(string topic, int limit, int? partition, long? offset, CancellationToken ct)
    {
        Calls.Add($"peek {topic} {limit} {partition}:{offset}");
        var window = offset is null ? messages.TakeLast(limit) : messages.Where(m => m.Partition == partition && m.Offset >= offset).Take(limit);
        var sampled = window
            .Select(m => new SampledMessage(m, injectionFlagged?.Contains(m.Coordinate) == true ? ["possible_prompt_injection"] : []))
            .ToList();
        return Task.FromResult(new DlqSample(topic, messages.Count, sampled, 0, Boundary));
    }

    public Task<string> GetSchemaAsync(string group, string artifactId, CancellationToken ct)
    {
        Calls.Add($"schema {group}/{artifactId}");
        return Task.FromResult(File.ReadAllText(DlqTestData.SchemaPath));
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

/// <summary>Scripted advisor: answers by the cluster's error type; records what it was asked.</summary>
internal sealed class ScriptedAdvisor(Func<FailureCluster, string?, FixSuggestion?> answer) : IFixAdvisor
{
    public ConcurrentQueue<(FailureCluster Cluster, string? Feedback)> Asked { get; } = new();

    public Task<AdvisorReply> SuggestAsync(FailureCluster cluster, string consumerSchemaJson, string boundary, string? feedback, CancellationToken ct)
    {
        Asked.Enqueue((cluster, feedback));
        var s = answer(cluster, feedback);
        return Task.FromResult(new AdvisorReply(s, s is null ? "scripted: no answer" : null, 500, "fake-model"));
    }

    /// <summary>What a competent model answers for shopflow's two poison variants.</summary>
    public static FixSuggestion? Competent(FailureCluster c, string? feedback) => c.ErrorType switch
    {
        "deserialization" => new FixSuggestion(DlqClassification.SchemaDrift, DlqFixFixType.JsonTransform,
            [.. c.Diff.CandidateRenames.Select(r => new TransformOp { Op = TransformOpOp.Rename, Path = Clustering.ToPointer(r.From), To = Clustering.ToPointer(r.To) })],
            "Producer renamed fields to snake_case."),
        "validation" => new FixSuggestion(DlqClassification.InvalidPayload, DlqFixFixType.Quarantine, [], "Negative quantity."),
        _ => new FixSuggestion(DlqClassification.DownstreamTimeout, DlqFixFixType.RetryWithBackoff, [], "Downstream timed out."),
    };
}

internal sealed class ListSink : IStepSink
{
    public ConcurrentQueue<(AgentStepKind Kind, string Summary)> Steps { get; } = new();

    public Task EmitAsync(AgentStepKind kind, string summary, CancellationToken ct)
    {
        Steps.Enqueue((kind, summary));
        return Task.CompletedTask;
    }
}

/// <summary>An IChatClient that returns canned text and usage, and records the prompts it got.</summary>
public sealed class FakeChatClient(Func<IList<ChatMessage>, string> reply) : IChatClient
{
    public ConcurrentQueue<(IList<ChatMessage> Messages, ChatOptions? Options)> Requests { get; } = new();

    public Task<ChatResponse> GetResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default)
    {
        var list = messages.ToList();
        Requests.Enqueue((list, options));
        return Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, reply(list)))
        {
            Usage = new UsageDetails { InputTokenCount = 900, OutputTokenCount = 100, TotalTokenCount = 1000 },
            ModelId = "fake-model",
        });
    }

    public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var response = await GetResponseAsync(messages, options, cancellationToken);
        foreach (var update in response.ToChatResponseUpdates())
        {
            yield return update;
        }
    }

    public object? GetService(Type serviceType, object? serviceKey = null) => null;

    public void Dispose()
    {
    }
}
