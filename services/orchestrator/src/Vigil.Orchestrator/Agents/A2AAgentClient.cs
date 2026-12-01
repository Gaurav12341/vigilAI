using System.Text.Json;
using A2A;
using Polly;
using Polly.Retry;

namespace Vigil.Orchestrator.Agents;

/// <summary>
/// <see cref="IAgentClient"/> over the A2A v1 JSON-RPC binding (A2A .NET SDK, preview). The only
/// file that references SDK types. Transient HTTP failures are retried; every call is safe to
/// retry (sends are deduplicated by contextId, see <c>InvestigateExecutor</c>).
/// </summary>
public sealed class A2AAgentClient : IAgentClient, IDisposable
{
    private static readonly ResiliencePipeline Retry = new ResiliencePipelineBuilder()
        .AddRetry(new RetryStrategyOptions
        {
            ShouldHandle = new PredicateBuilder().Handle<HttpRequestException>().Handle<TimeoutException>(),
            MaxRetryAttempts = 3,
            BackoffType = DelayBackoffType.Exponential,
            UseJitter = true,
            Delay = TimeSpan.FromMilliseconds(500),
        })
        .Build();

    private readonly A2AClient _client;

    public A2AAgentClient(Uri endpoint, HttpClient http) => _client = new A2AClient(endpoint, http);

    /// <summary>The SDK client does not own the HttpClient (its Dispose is a no-op).</summary>
    public void Dispose() => _client.Dispose();

    public async Task<AgentTaskSnapshot> StartTaskAsync(string contextId, string messageId, JsonElement input, CancellationToken ct)
    {
        var request = new SendMessageRequest
        {
            Message = new Message
            {
                Role = Role.User,
                MessageId = messageId,
                ContextId = contextId,
                Parts = [Part.FromData(input)],
            },
            Configuration = new SendMessageConfiguration { ReturnImmediately = true },
        };
        var response = await Call(async t => await _client.SendMessageAsync(request, t), null, ct);
        return response.Task is { } task
            ? Map(task)
            : throw new InvalidOperationException("Agent answered with a message instead of a task; long-running work must be a task");
    }

    public async Task<AgentTaskSnapshot?> FindTaskByContextAsync(string contextId, CancellationToken ct)
    {
        var response = await Call(
            async t => await _client.ListTasksAsync(new ListTasksRequest { ContextId = contextId, PageSize = 10, IncludeArtifacts = true }, t), null, ct);
        var task = response.Tasks?.FirstOrDefault(t => t.ContextId == contextId);
        return task is null ? null : Map(task);
    }

    public async Task<AgentTaskSnapshot> GetTaskAsync(string taskId, CancellationToken ct)
    {
        var task = await Call(async t => await _client.GetTaskAsync(new GetTaskRequest { Id = taskId }, t), taskId, ct);
        return Map(task);
    }

    public async Task CancelTaskAsync(string taskId, CancellationToken ct) =>
        await Call(async t => await _client.CancelTaskAsync(new CancelTaskRequest { Id = taskId }, t), taskId, ct);

    /// <summary>Retries transient HTTP failures and maps SDK errors to the wrapper's exceptions.</summary>
    private static async Task<T> Call<T>(Func<CancellationToken, ValueTask<T>> call, string? taskId, CancellationToken ct)
    {
        try
        {
            return await Retry.ExecuteAsync(call, ct);
        }
        catch (A2AException ex) when (ex.ErrorCode == A2AErrorCode.TaskNotFound && taskId is not null)
        {
            throw new AgentTaskNotFoundException(taskId, ex);
        }
        catch (A2AException ex)
        {
            throw new AgentCallException($"A2A error {ex.ErrorCode}: {ex.Message}", ex);
        }
    }

    internal static AgentTaskSnapshot Map(AgentTask task)
    {
        var artifacts = (task.Artifacts ?? []).Select(a => new AgentArtifact(
            a.ArtifactId,
            a.Name,
            a.Parts?.FirstOrDefault(p => p.ContentCase == PartContentCase.Data)?.Data,
            a.Metadata is null ? new Dictionary<string, JsonElement>() : new Dictionary<string, JsonElement>(a.Metadata))).ToList();
        var statusText = task.Status.Message?.Parts?.FirstOrDefault(p => p.ContentCase == PartContentCase.Text)?.Text;
        return new AgentTaskSnapshot(task.Id, task.ContextId, MapState(task.Status.State), statusText, artifacts);
    }

    private static AgentTaskState MapState(TaskState state) => state switch
    {
        TaskState.Submitted => AgentTaskState.Submitted,
        TaskState.Working => AgentTaskState.Working,
        TaskState.InputRequired => AgentTaskState.InputRequired,
        TaskState.AuthRequired => AgentTaskState.AuthRequired,
        TaskState.Completed => AgentTaskState.Completed,
        TaskState.Failed => AgentTaskState.Failed,
        TaskState.Canceled => AgentTaskState.Canceled,
        TaskState.Rejected => AgentTaskState.Rejected,
        _ => AgentTaskState.Unknown,
    };
}

/// <summary>Agent name → A2A client, from configuration.</summary>
public sealed class AgentDirectory(IHttpClientFactory httpFactory, Microsoft.Extensions.Options.IOptions<OrchestratorOptions> options) : IAgentDirectory
{
    public const string RcaAgent = "rca-agent";
    public const string DlqAgent = "dlq-agent";

    public IAgentClient Resolve(string agent) => agent switch
    {
        RcaAgent => new A2AAgentClient(options.Value.RcaAgentUrl, httpFactory.CreateClient(RcaAgent)),
        DlqAgent => new A2AAgentClient(options.Value.DlqAgentUrl, httpFactory.CreateClient(DlqAgent)),
        _ => throw new ArgumentException($"No A2A endpoint configured for agent '{agent}'", nameof(agent)),
    };
}
