using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Vigil.Contracts;
using Vigil.Orchestrator.Agents;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Telemetry;
using Vigil.Orchestrator.Workflow;

namespace Vigil.Orchestrator.Tests;

/// <summary>
/// The real A2A .NET client against a fake A2A v1 JSON-RPC server that replays rca-agent's wire
/// format (captured from the live service). Checks the protocol mapping and that only the send
/// carries the incident's traceparent: polls must stay out of the incident trace.
/// </summary>
[Collection(nameof(OrchestratorIntegration))]
public sealed class A2AWireTests(OrchestratorFixture fixture) : IAsyncLifetime
{
    private readonly ConcurrentQueue<(string Method, string? TraceParent)> _calls = new();
    private WebApplication _server = null!;
    private string _context = "";
    private int _gets;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        _server = builder.Build();
        _server.MapPost("/a2a", (Func<HttpContext, Task<IResult>>)HandleAsync);
        await _server.StartAsync(Ct);
    }

    public async ValueTask DisposeAsync() => await _server.DisposeAsync();

    [Fact]
    public async Task SendIsTracedPollsAreNotAndTheTaskMapsToADiagnosis()
    {
        var address = _server.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
        var http = fixture.Services.GetRequiredService<IHttpClientFactory>().CreateClient(AgentDirectory.RcaAgent);
        using var client = new A2AAgentClient(new Uri(address + "/a2a"), http);

        var store = fixture.Services.GetRequiredService<IncidentStore>();
        var u = Guid.NewGuid().ToString("N");
        var signal = new Signal
        {
            SignalId = "sig-" + u[..20],
            Source = SignalSource.Alertmanager,
            Kind = "ShopflowMemoryHigh",
            Labels = new Dictionary<string, string> { ["alertname"] = "ShopflowMemoryHigh", ["u"] = u },
            FirstSeen = DateTimeOffset.UtcNow,
            Fingerprint = u[..16],
        };
        using var root = OrchestratorTelemetry.Source.StartActivity("test.incident", ActivityKind.Server);
        Assert.NotNull(root);
        var id = (await store.OpenIncidentAsync("t", "ce-" + u, signal, Skill.Rca, TimeSpan.FromMinutes(5), OrchestratorTelemetry.TraceParentOf(root), Ct)).IncidentId!;
        Activity.Current = null;
        fixture.Agent.Delegate(id, client);

        Assert.Null(await fixture.Services.GetRequiredService<IncidentRunner>().RunOnceAsync(id, Ct));

        var incident = await store.GetIncidentAsync(id, Ct);
        Assert.Equal(IncidentState.AwaitingApproval, incident!.State);
        Assert.Contains(await store.ListStepsAsync(id, Ct), s => s.StepId.EndsWith(":step-0001", StringComparison.Ordinal));
        Assert.Equal(2592, incident.LlmTokensUsed); // protobuf double 2592.0 read correctly

        var incidentTrace = root.TraceId.ToHexString();
        var calls = _calls.ToArray();
        var send = Assert.Single(calls, c => c.Method == "SendMessage");
        Assert.Equal(incidentTrace, send.TraceParent?.Split('-')[1]);
        var polls = calls.Where(c => c.Method == "GetTask").ToList();
        Assert.True(polls.Count >= 3);
        Assert.All(polls, p => Assert.NotEqual(incidentTrace, p.TraceParent?.Split('-')[1]));
    }

    private async Task<IResult> HandleAsync(HttpContext ctx)
    {
        var body = (await JsonNode.ParseAsync(ctx.Request.Body, cancellationToken: ctx.RequestAborted))!;
        var method = body["method"]!.GetValue<string>();
        _calls.Enqueue((method, ctx.Request.Headers.TraceParent.FirstOrDefault()));
        var p = body["params"]!;
        JsonNode result;
        switch (method)
        {
            case "ListTasks":
                result = new JsonObject { ["tasks"] = new JsonArray(), ["pageSize"] = 10, ["totalSize"] = 0, ["nextPageToken"] = "" };
                break;
            case "SendMessage":
                _context = p["message"]!["contextId"]!.GetValue<string>();
                _gets = 0;
                result = new JsonObject { ["task"] = TaskJson(done: false) };
                break;
            case "GetTask": // completes on the third poll
                result = TaskJson(done: Interlocked.Increment(ref _gets) >= 3);
                break;
            default:
                throw new InvalidOperationException(method);
        }

        return Results.Json(new JsonObject { ["jsonrpc"] = "2.0", ["id"] = body["id"]!.DeepClone(), ["result"] = result });
    }

    private JsonObject TaskJson(bool done)
    {
        var contextId = _context;
        var incidentId = contextId.Split(':')[0];
        var step = JsonNode.Parse($$"""
            {"artifactId":"step-0001","name":"AgentStep","parts":[{"data":{"kind":"llm_call","incidentId":"{{incidentId}}","traceId":"50abd6cae23c1dc301c32609b7269ecf","agent":"rca-agent","stepId":"step-0001","summary":"vigil-default: 1794 tokens in, 798 out (total 2592)"},"filename":"","mediaType":""}],"metadata":{"llmTokens":2592.0,"toolCalls":0.0},"description":"","extensions":[]}
            """)!;
        var artifacts = new JsonArray(step);
        if (done)
        {
            artifacts.Add(new JsonObject { ["artifactId"] = "diagnosis", ["name"] = "Diagnosis", ["parts"] = new JsonArray(new JsonObject { ["data"] = JsonNode.Parse(FakeAgent.Diagnosis) }) });
        }

        return new JsonObject
        {
            ["id"] = "fcb0255c-d76c-4c04-a0aa-e0c6e4cdd686",
            ["contextId"] = contextId,
            ["status"] = new JsonObject { ["state"] = done ? "TASK_STATE_COMPLETED" : "TASK_STATE_WORKING", ["timestamp"] = "2026-11-28T16:14:32.637782Z" },
            ["artifacts"] = artifacts,
        };
    }
}
