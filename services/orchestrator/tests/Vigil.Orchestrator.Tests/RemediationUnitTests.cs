using System.Collections.Concurrent;
using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Vigil.Contracts;
using Vigil.Orchestrator.Executor;
using Vigil.Orchestrator.Remediation;

namespace Vigil.Orchestrator.Tests;

public sealed class ActionCatalogTests
{
    private static readonly JsonSerializerOptions WebJson = new(JsonSerializerDefaults.Web);

    private static Dictionary<string, string> P(params (string K, string V)[] kv) => kv.ToDictionary(x => x.K, x => x.V, StringComparer.Ordinal);

    [Fact]
    public void RestartInShopflowIsValidAndLowRisk()
    {
        var a = ActionCatalog.Validate(ActionType.RestartDeployment, P(("namespace", "shopflow"), ("deployment", "shopflow")), out var error);
        Assert.Null(error);
        Assert.Equal(Risk.Low, a!.Spec.Risk);
        Assert.False(a.Spec.Reversible);
    }

    [Theory]
    [InlineData("kube-system", "shopflow", "outside the executor's scope")]
    [InlineData("shopflow", "Shop_Flow", "invalid deployment name")]
    public void TargetOutsideScopeIsRefused(string ns, string deployment, string expected)
    {
        Assert.Null(ActionCatalog.Validate(ActionType.RestartDeployment, P(("namespace", ns), ("deployment", deployment)), out var error));
        Assert.Contains(expected, error, StringComparison.Ordinal);
    }

    [Fact]
    public void UnknownAndMissingParametersAreRefused()
    {
        Assert.Null(ActionCatalog.Validate(ActionType.RestartDeployment, P(("namespace", "shopflow"), ("deployment", "shopflow"), ("command", "rm -rf /")), out var e1));
        Assert.Contains("unknown parameter", e1, StringComparison.Ordinal);
        Assert.Null(ActionCatalog.Validate(ActionType.ScaleDeployment, P(("namespace", "shopflow"), ("deployment", "shopflow")), out var e2));
        Assert.Contains("missing parameter", e2, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("0", false)]
    [InlineData("1", true)]
    [InlineData("5", true)]
    [InlineData("6", false)]
    [InlineData("-1", false)]
    [InlineData("two", false)]
    public void ScaleIsBounded(string replicas, bool ok)
    {
        var a = ActionCatalog.Validate(ActionType.ScaleDeployment, P(("namespace", "shopflow"), ("deployment", "shopflow"), ("replicas", replicas)), out _);
        Assert.Equal(ok, a is not null);
    }

    [Theory]
    [InlineData("DB_POOL_SIZE", "20", true)]
    [InlineData("DB_POOL_SIZE", "1000", false)]
    [InlineData("ASPNETCORE_URLS", "http://evil", false)]
    public void ApplyConfigOnlyAcceptsAllowListedKeysInBounds(string key, string value, bool ok)
    {
        var a = ActionCatalog.Validate(ActionType.ApplyConfig, P(("namespace", "shopflow"), ("deployment", "shopflow"), ("key", key), ("value", value)), out _);
        Assert.Equal(ok, a is not null);
    }

    [Fact]
    public void ReplayDlqIsNotRunFromAnRcaProposal() =>
        Assert.Null(ActionCatalog.Validate(ActionType.ReplayDlq, P(("topic", "shopflow.orders.dlq"), ("maxMessages", "10")), out _));

    [Theory]
    [InlineData("512Mi", 512L << 20)]
    [InlineData("1Gi", 1L << 30)]
    [InlineData("2048Ki", 2L << 20)]
    [InlineData("1000", 1000L)]
    [InlineData("1.5Gi", null)]
    [InlineData("512MB", null)]
    [InlineData("-1Mi", null)]
    public void ParsesMemoryQuantities(string q, long? bytes) => Assert.Equal(bytes, ActionCatalog.ParseMemoryBytes(q));

    [Theory]
    [InlineData("500m", 500_000_000L)]
    [InlineData("1.5", 1_500_000_000L)]
    [InlineData("0", null)]
    [InlineData("lots", null)]
    public void ParsesCpuQuantities(string q, long? nanos) => Assert.Equal(nanos, ActionCatalog.ParseCpuNanos(q));

    [Theory]
    [InlineData(384, 576, true)]
    [InlineData(384, 577, false)]
    [InlineData(384, 192, true)]
    [InlineData(384, 191, false)]
    [InlineData(0, 100, false)]
    public void ResourceChangesAreBoundedToFiftyPercent(long current, long target, bool ok) =>
        Assert.Equal(ok, ActionCatalog.WithinResourceBounds(current, target));

    [Fact]
    public void EveryCategoryHasAVerificationCheckWithAWindowPlaceholder()
    {
        foreach (var category in Enum.GetValues<RcaCategory>())
        {
            var check = ActionCatalog.VerificationFor(category);
            Assert.Contains("[{window}s]", check.Promql, StringComparison.Ordinal);
            Assert.InRange(check.WindowSeconds, 1, 3600);
        }
    }

    [Fact]
    public void ProposalTakesActionFromTheAgentButRiskAndChecksFromTheCatalog()
    {
        var diagnosis = JsonSerializer.Deserialize<Diagnosis>(FakeAgent.Diagnosis, WebJson)!;
        var proposal = ProposalBuilder.Build("inc-1", diagnosis, "lite", out _, out var error);
        Assert.Null(error);
        Assert.Equal("inc-1:p1", proposal!.ProposalId);
        Assert.Equal(ActionType.RestartDeployment, proposal.Action);
        Assert.Equal(Risk.Low, proposal.Risk);
        Assert.Equal(ActionCatalog.VerificationFor(RcaCategory.Oom).Promql, proposal.Verification.Promql);
        Assert.Contains("shopflow/shopflow", proposal.BlastRadius, StringComparison.Ordinal);
        Assert.Single(proposal.Evidence);
    }

    [Theory]
    [InlineData(1.0, VerificationCheckComparator.Lt, 2.0, true)]
    [InlineData(2.0, VerificationCheckComparator.Lt, 2.0, false)]
    [InlineData(2.0, VerificationCheckComparator.Lte, 2.0, true)]
    [InlineData(3.0, VerificationCheckComparator.Gt, 2.0, true)]
    [InlineData(2.0, VerificationCheckComparator.Gte, 2.0, true)]
    [InlineData(2.0, VerificationCheckComparator.Eq, 2.0, true)]
    public void ComparesObservedValues(double observed, VerificationCheckComparator cmp, double threshold, bool expected) =>
        Assert.Equal(expected, ActionCatalog.Compare(observed, cmp, threshold));
}

public sealed class ApprovalPolicyTests
{
    private static RemediationProposal Proposal(Risk risk, string ns) => new()
    {
        ProposalId = "p",
        IncidentId = "i",
        Action = ActionType.RestartDeployment,
        Risk = risk,
        Params = new Dictionary<string, string> { ["namespace"] = ns, ["deployment"] = "shopflow" },
        BlastRadius = "x",
        RollbackPlan = "x",
        Verification = ActionCatalog.VerificationFor(RcaCategory.Oom),
    };

    [Fact]
    public void HumansApproveEverythingByDefault() =>
        Assert.Null(new ApprovalPolicy(Options.Create(new OrchestratorOptions())).AutoApproveReason(Proposal(Risk.Low, "shopflow")));

    [Theory]
    [InlineData(Risk.Low, "shopflow", true)]
    [InlineData(Risk.Medium, "shopflow", false)]
    [InlineData(Risk.High, "shopflow", false)]
    [InlineData(Risk.Low, "default", false)]
    public void AutoApproveOnlyCoversLowRiskInShopflow(Risk risk, string ns, bool auto)
    {
        var policy = new ApprovalPolicy(Options.Create(new OrchestratorOptions { AutoApprove = true }));
        Assert.Equal(auto, policy.AutoApproveReason(Proposal(risk, ns)) is not null);
    }
}

public sealed class DockerAdapterTests
{
    private static ValidatedAction Action(ActionType type, params (string, string)[] extra)
    {
        var p = new Dictionary<string, string>(StringComparer.Ordinal) { ["namespace"] = "shopflow", ["deployment"] = "shopflow" };
        foreach (var (k, v) in extra)
        {
            p[k] = v;
        }

        return ActionCatalog.Validate(type, p, out var error) ?? throw new InvalidOperationException(error);
    }

    private static (DockerAdapter Adapter, FakeDocker Docker) Create()
    {
        var docker = new FakeDocker();
        var http = new HttpClient(docker) { BaseAddress = new Uri("http://docker-proxy:2375") };
        return (new DockerAdapter(http, Options.Create(new OrchestratorOptions { ExecutorAdapter = "docker" })), docker);
    }

    [Fact]
    public async Task RestartPostsToTheMappedContainerOnly()
    {
        var (adapter, docker) = Create();
        var action = Action(ActionType.RestartDeployment);
        var before = await adapter.InspectAsync(action, CancellationToken.None);
        Assert.Equal(384L << 20, before.MemoryBytes);
        Assert.Null(await adapter.DryRunAsync(action, before, CancellationToken.None));

        await adapter.ApplyAsync(action, before, CancellationToken.None);

        Assert.Equal(["GET /v1.44/containers/vigil-shopflow-1/json", "POST /v1.44/containers/vigil-shopflow-1/restart?t=10"], docker.Requests.Select(r => r.Line));
        Assert.True(await adapter.IsAppliedAsync(action, before, CancellationToken.None)); // StartedAt changed
        Assert.NotNull(await adapter.RollbackAsync(action, before, CancellationToken.None)); // not reversible
    }

    [Fact]
    public async Task PatchUpdatesMemoryWithinBoundsAndRollsBackToTheSnapshot()
    {
        var (adapter, docker) = Create();
        var action = Action(ActionType.PatchResources, ("container", "shopflow"), ("memoryLimit", "512Mi"));
        var before = await adapter.InspectAsync(action, CancellationToken.None);
        Assert.Null(await adapter.DryRunAsync(action, before, CancellationToken.None));

        await adapter.ApplyAsync(action, before, CancellationToken.None);
        Assert.Equal(512L << 20, docker.Memory);
        Assert.True(await adapter.IsAppliedAsync(action, before, CancellationToken.None));
        Assert.Null(await adapter.RollbackAsync(action, before, CancellationToken.None));
        Assert.Equal(384L << 20, docker.Memory);
        var update = docker.Requests.First(r => r.Line.EndsWith("/update", StringComparison.Ordinal));
        Assert.Equal(1024L << 20, JsonDocument.Parse(update.Body!).RootElement.GetProperty("MemorySwap").GetInt64());
    }

    [Theory]
    [InlineData("1Gi", "outside ±50%")]
    [InlineData("128Mi", "outside ±50%")]
    public async Task DryRunRefusesOutOfBoundsPatches(string limit, string expected)
    {
        var (adapter, docker) = Create();
        var action = Action(ActionType.PatchResources, ("container", "shopflow"), ("memoryLimit", limit));
        var before = await adapter.InspectAsync(action, CancellationToken.None);
        Assert.Contains(expected, await adapter.DryRunAsync(action, before, CancellationToken.None), StringComparison.Ordinal);
        Assert.DoesNotContain(docker.Requests, r => r.Line.StartsWith("POST", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ActionsTheLiteProfileCannotDoFailTheDryRun()
    {
        var (adapter, _) = Create();
        var action = Action(ActionType.ScaleDeployment, ("replicas", "2"));
        Assert.False(adapter.Supports(action.Action));
        Assert.Contains("not supported in the lite profile", await adapter.DryRunAsync(action, new TargetState("x", true, "t", 1, 0, 1), CancellationToken.None), StringComparison.Ordinal);
    }

    /// <summary>Docker Engine API stand-in for one container.</summary>
    private sealed class FakeDocker : HttpMessageHandler
    {
        public ConcurrentQueue<(string Line, string? Body)> Requests { get; } = new();

        public long Memory { get; private set; } = 384L << 20;

        private int _starts;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var body = request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken);
            Requests.Enqueue(($"{request.Method} {request.RequestUri!.PathAndQuery}", body));
            var path = request.RequestUri.AbsolutePath;
            if (request.Method == HttpMethod.Get && path.EndsWith("/json", StringComparison.Ordinal))
            {
                var json = $$$"""{"State":{"Running":true,"StartedAt":"2026-11-28T00:00:0{{{_starts}}}Z"},"HostConfig":{"Memory":{{{Memory}}},"NanoCpus":0}}""";
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/json") };
            }

            if (path.EndsWith("/restart", StringComparison.Ordinal))
            {
                _starts++;
                return new HttpResponseMessage(HttpStatusCode.NoContent);
            }

            if (path.EndsWith("/update", StringComparison.Ordinal))
            {
                Memory = JsonDocument.Parse(body!).RootElement.GetProperty(nameof(Memory)).GetInt64();
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("{\"Warnings\":[]}") };
            }

            return new HttpResponseMessage(HttpStatusCode.Forbidden);
        }
    }
}

public sealed class PrometheusQueryTests
{
    [Theory]
    [InlineData("""{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"3.5"]},{"metric":{},"value":[1,"7"]}]}}""", 7.0)]
    [InlineData("""{"status":"success","data":{"resultType":"vector","result":[]}}""", null)]
    [InlineData("""{"status":"success","data":{"resultType":"scalar","result":[1,"0.25"]}}""", 0.25)]
    [InlineData("""{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"NaN"]}]}}""", null)]
    public async Task ReadsTheMaximumOfAVector(string body, double? expected)
    {
        using var http = new HttpClient(new Static(body)) { BaseAddress = new Uri("http://prometheus:9090") };
        Assert.Equal(expected, await new PrometheusQuery(http).QueryAsync("up", CancellationToken.None));
    }

    private sealed class Static(string body) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(body, Encoding.UTF8, "application/json") });
    }
}
