using System.Text.Json;
using A2A;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Vigil.DlqAgent.Tools;
using static Vigil.Dlq.Tests.DlqTestData;

namespace Vigil.DlqAgent.Tests;

/// <summary>
/// The agent over real A2A JSON-RPC (SDK client → SDK server), with mcp-tools and the LLM faked:
/// send with ReturnImmediately, poll tasks/get, find the task again by contextId, read artifacts.
/// </summary>
public sealed class A2AEndToEndTests : IClassFixture<A2AEndToEndTests.Factory>
{
    private readonly Factory _factory;

    public A2AEndToEndTests(Factory factory) => _factory = factory;

    public sealed class Factory : WebApplicationFactory<Program>
    {
        public FakeToolbox Tools { get; } = new([.. Enumerable.Range(0, 20).Select(i => DeadLetter(i, Drifted(i))), .. Enumerable.Range(20, 6).Select(i => DeadLetter(i, Invalid(i)))]);

        /// <summary>Answers like a competent model, keyed on the error type in the prompt.</summary>
        public FakeChatClient Chat { get; } = new(messages => messages.Last().Text.Contains("errorType: deserialization", StringComparison.Ordinal)
            ? """{"classification":"schema_drift","fixType":"json_transform","transform":[{"op":"rename","path":"/customer_id","to":"/customerId"},{"op":"rename","path":"/items/*/unit_price","to":"/items/*/unitPrice"}],"rationale":"snake_case producer"}"""
            : """{"classification":"invalid_payload","fixType":"quarantine","transform":[],"rationale":"negative quantity"}""");

        protected override void ConfigureWebHost(Microsoft.AspNetCore.Hosting.IWebHostBuilder builder) =>
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IDlqToolboxFactory>();
                s.AddSingleton<IDlqToolboxFactory>(Tools);
                s.RemoveAll<IChatClient>();
                s.AddSingleton<IChatClient>(Chat);
            });
    }

    [Fact]
    public async Task TriageTaskRunsToCompletionWithStepAndFixArtifacts()
    {
        var ct = TestContext.Current.CancellationToken;
        using var http = _factory.CreateClient();
        using var client = new A2AClient(new Uri(http.BaseAddress!, "/a2a"), http);
        var contextId = "inc-e2e:investigate";
        var input = JsonSerializer.SerializeToElement(new
        {
            incidentId = "inc-e2e",
            stepId = "investigate",
            dlqTopic = "shopflow.orders.dlq",
            targetTopic = "shopflow.orders.v1",
            consumerSchema = new { group = "shopflow", artifactId = "shopflow.orders.v1" },
            sampleSize = 50.0, // A2A peers may send whole numbers as doubles
            budget = new { maxToolCalls = 6, maxLlmTokens = 20000, deadlineSeconds = 300 },
        });

        var sent = await client.SendMessageAsync(new SendMessageRequest
        {
            Message = new Message { Role = Role.User, MessageId = contextId + ":1", ContextId = contextId, Parts = [Part.FromData(input)] },
            Configuration = new SendMessageConfiguration { ReturnImmediately = true },
        }, ct);
        Assert.NotNull(sent.Task);

        var found = await client.ListTasksAsync(new ListTasksRequest { ContextId = contextId, PageSize = 10 }, ct);
        Assert.Contains(found.Tasks ?? [], t => t.Id == sent.Task.Id);

        AgentTask task = sent.Task;
        for (var i = 0; i < 100 && !task.Status.State.IsTerminal(); i++)
        {
            await Task.Delay(100, ct);
            task = await client.GetTaskAsync(new GetTaskRequest { Id = task.Id }, ct);
        }

        Assert.Equal(TaskState.Completed, task.Status.State);
        var artifacts = task.Artifacts ?? [];
        var fixes = artifacts.Where(a => a.ArtifactId.StartsWith("fix-", StringComparison.Ordinal)).Select(a => a.Parts![0].Data!.Value).ToList();
        Assert.Equal(2, fixes.Count);
        Assert.Equal("json_transform", fixes[0].GetProperty("fixType").GetString());
        Assert.Equal(20, fixes[0].GetProperty("validation").GetProperty("passed").GetDouble());
        Assert.Equal("quarantine", fixes[1].GetProperty("fixType").GetString());
        var steps = artifacts.Where(a => a.ArtifactId.StartsWith("step-", StringComparison.Ordinal)).ToList();
        Assert.True(steps.Count >= 6, $"{steps.Count} steps");
        Assert.All(steps, s => Assert.Equal("dlq-agent", s.Parts![0].Data!.Value.GetProperty("agent").GetString()));
        Assert.Equal(2000, artifacts.Last().Metadata!["llmTokens"].GetDouble());
    }

    [Fact]
    public async Task InvalidRequestIsRejected()
    {
        var ct = TestContext.Current.CancellationToken;
        using var http = _factory.CreateClient();
        using var client = new A2AClient(new Uri(http.BaseAddress!, "/a2a"), http);

        var sent = await client.SendMessageAsync(new SendMessageRequest
        {
            Message = new Message { Role = Role.User, MessageId = "bad:1", ContextId = "bad", Parts = [Part.FromData(JsonSerializer.SerializeToElement(new { incidentId = "x" }))] },
        }, ct);

        Assert.Equal(TaskState.Rejected, sent.Task?.Status.State);
    }

    [Fact]
    public async Task AgentCardIsPublished()
    {
        using var http = _factory.CreateClient();
        using var doc = JsonDocument.Parse(await http.GetStringAsync(new Uri("/.well-known/agent-card.json", UriKind.Relative), TestContext.Current.CancellationToken));
        Assert.Equal("dlq-agent", doc.RootElement.GetProperty("name").GetString());
    }
}
