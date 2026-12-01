using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Vigil.Orchestrator.Agents;

namespace Vigil.Orchestrator.Tests;

/// <summary>How the fake agent behaves for one incident.</summary>
/// <remarks><see cref="Results"/> replaces the Diagnosis artifact (e.g. dlq-agent's fix-N DlqFix artifacts).</remarks>
public sealed record AgentScript(int Steps = 3, bool NeverFinish = false, bool Fail = false, bool ForgetTasks = false, string? DiagnosisJson = null,
    IReadOnlyList<(string ArtifactId, string Json)>? Results = null);

/// <summary>
/// Scripted A2A agent: each GetTask call advances the task by one step artifact; after
/// <see cref="AgentScript.Steps"/> it completes with a Diagnosis artifact. Counts calls so tests can
/// prove that a resumed workflow re-attaches instead of re-sending.
/// </summary>
public sealed class FakeAgent : IAgentClient, IAgentDirectory
{
    private readonly ConcurrentDictionary<string, AgentScript> _scripts = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, FakeTask> _tasks = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, IAgentClient> _delegated = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, IAgentClient> _delegatedTasks = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, int> StartCalls { get; } = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, int> FindCalls { get; } = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, int> CancelCalls { get; } = new(StringComparer.Ordinal);

    /// <summary>The input of the last task started per incident.</summary>
    public ConcurrentDictionary<string, JsonElement> Inputs { get; } = new(StringComparer.Ordinal);

    public IAgentClient Resolve(string agent) => this;

    public void Script(string incidentId, AgentScript script) => _scripts[incidentId] = script;

    /// <summary>Route one incident to a real client (e.g. the A2A SDK client against a fake server).</summary>
    public void Delegate(string incidentId, IAgentClient client) => _delegated[incidentId] = client;

    /// <summary>Steps delivered so far for an incident (across tasks).</summary>
    public int Delivered(string incidentId) => _tasks.Values.Where(t => t.IncidentId == incidentId).Sum(t => t.Delivered);

    public async Task<AgentTaskSnapshot> StartTaskAsync(string contextId, string messageId, JsonElement input, CancellationToken ct)
    {
        var incidentId = input.GetProperty("incidentId").GetString()!;
        StartCalls.AddOrUpdate(incidentId, 1, (_, n) => n + 1);
        if (_delegated.TryGetValue(incidentId, out var real))
        {
            var started = await real.StartTaskAsync(contextId, messageId, input, ct);
            _delegatedTasks[started.TaskId] = real;
            return started;
        }

        Inputs[incidentId] = input.Clone();
        // DLQ incidents are opened by the watcher, so tests script them by topic.
        var script = _scripts.GetValueOrDefault(incidentId)
            ?? (input.TryGetProperty("dlqTopic", out var topic) ? _scripts.GetValueOrDefault(topic.GetString()!) : null)
            ?? new AgentScript();
        var task = new FakeTask(Guid.NewGuid().ToString("N"), contextId, incidentId, script);
        _tasks[task.Id] = task;
        return task.Snapshot();
    }

    public Task<AgentTaskSnapshot?> FindTaskByContextAsync(string contextId, CancellationToken ct)
    {
        if (_delegated.TryGetValue(contextId.Split(':')[0], out var real))
        {
            return real.FindTaskByContextAsync(contextId, ct);
        }

        FindCalls.AddOrUpdate(contextId, 1, (_, n) => n + 1);
        var task = _tasks.Values.FirstOrDefault(t => t.ContextId == contextId && !t.Script.ForgetTasks);
        return Task.FromResult(task?.Snapshot());
    }

    public Task<AgentTaskSnapshot> GetTaskAsync(string taskId, CancellationToken ct)
    {
        if (_delegatedTasks.TryGetValue(taskId, out var real))
        {
            return real.GetTaskAsync(taskId, ct);
        }

        if (!_tasks.TryGetValue(taskId, out var task) || task.Script.ForgetTasks && task.Delivered >= 1)
        {
            if (task is not null)
            {
                _tasks.TryRemove(taskId, out _);
            }

            throw new AgentTaskNotFoundException(taskId);
        }

        task.Advance();
        return Task.FromResult(task.Snapshot());
    }

    public Task CancelTaskAsync(string taskId, CancellationToken ct)
    {
        if (_tasks.TryGetValue(taskId, out var task))
        {
            CancelCalls.AddOrUpdate(task.IncidentId, 1, (_, n) => n + 1);
            task.Canceled = true;
        }

        return Task.CompletedTask;
    }

    private sealed class FakeTask(string id, string contextId, string incidentId, AgentScript script)
    {
        private readonly Lock _lock = new();

        public string Id { get; } = id;

        public string ContextId { get; } = contextId;

        public string IncidentId { get; } = incidentId;

        public AgentScript Script { get; } = script;

        public int Delivered { get; private set; }

        public bool Canceled { get; set; }

        public void Advance()
        {
            lock (_lock)
            {
                if (Script.NeverFinish || Delivered < Script.Steps)
                {
                    Delivered++;
                }
            }
        }

        public AgentTaskSnapshot Snapshot()
        {
            lock (_lock)
            {
                var artifacts = Enumerable.Range(1, Delivered).Select(Step).ToList();
                var state = AgentTaskState.Working;
                string? text = null;
                if (Canceled)
                {
                    state = AgentTaskState.Canceled;
                }
                else if (!Script.NeverFinish && Delivered >= Script.Steps)
                {
                    if (Script.Fail)
                    {
                        state = AgentTaskState.Failed;
                        text = "LLM provider unavailable";
                    }
                    else
                    {
                        state = AgentTaskState.Completed;
                        artifacts.AddRange(Script.Results is { } results
                            ? results.Select(r => new AgentArtifact(r.ArtifactId, "DlqFix", Json(r.Json), new Dictionary<string, JsonElement>()))
                            : [new AgentArtifact("diagnosis", "Diagnosis", Json(Script.DiagnosisJson ?? Diagnosis), new Dictionary<string, JsonElement>())]);
                    }
                }

                return new AgentTaskSnapshot(Id, ContextId, state, text, artifacts);
            }
        }

        private AgentArtifact Step(int n)
        {
            var stepId = "step-" + n.ToString("D4", CultureInfo.InvariantCulture);
            var kind = (n % 3) switch { 1 => "thought", 2 => "tool_call", _ => "tool_result" };
            var data = Json($$"""
                {"incidentId":"{{IncidentId}}","stepId":"{{stepId}}","agent":"rca-agent","kind":"{{kind}}","summary":"fake step {{n}}","traceId":"0123456789abcdef0123456789abcdef"}
                """);
            var meta = new Dictionary<string, JsonElement> { ["llmTokens"] = Json((n * 1000).ToString(CultureInfo.InvariantCulture) + ".0") };
            return new AgentArtifact(stepId, "AgentStep", data, meta);
        }
    }

    public const string Diagnosis = """
        {"rootCause":"shopflow working set grows with every request until the process is OOM-killed and restarts","category":"oom","confidence":0.9,
         "evidence":[{"tool":"obs.promql_range","query":"dotnet_process_memory_working_set_bytes","finding":"monotonic growth to 356MiB, then a new instance"}],
         "proposedAction":{"action":"restart_deployment","params":{"namespace":"shopflow","deployment":"shopflow"}}}
        """;

    /// <summary>The default OOM diagnosis, proposing <paramref name="action"/> with <paramref name="paramsJson"/>.</summary>
    public static string DiagnosisWith(string action, string paramsJson) => $$$"""
        {"rootCause":"shopflow working set grows with every request","category":"oom","confidence":0.9,
         "evidence":[{"tool":"obs.promql_range","query":"dotnet_process_memory_working_set_bytes","finding":"monotonic growth"}],
         "proposedAction":{"action":"{{{action}}}","params":{{{paramsJson}}}}}
        """;

    private static JsonElement Json(string s)
    {
        using var doc = JsonDocument.Parse(s);
        return doc.RootElement.Clone();
    }
}
