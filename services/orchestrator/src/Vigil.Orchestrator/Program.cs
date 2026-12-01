using Microsoft.Extensions.Options;
using Npgsql;
using Vigil.Orchestrator;
using Vigil.Orchestrator.Agents;
using Vigil.Orchestrator.Api;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Dlq;
using Vigil.Orchestrator.Executor;
using Vigil.Orchestrator.Ingest;
using Vigil.Orchestrator.Messaging;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Remediation;
using Vigil.Orchestrator.Telemetry;
using Vigil.Orchestrator.Workflow;
using Vigil.ServiceDefaults;

var builder = WebApplication.CreateBuilder(args);
builder.AddVigilServiceDefaults("orchestrator", new VigilServiceOptions
{
    // Agent Framework emits workflow/executor spans from this source.
    ActivitySources = [OrchestratorTelemetry.Name, "Microsoft.Agents.AI.Workflows"],
    Meters = [OrchestratorTelemetry.Name],
});

builder.Services.AddOptions<OrchestratorOptions>()
    .Bind(builder.Configuration.GetSection(OrchestratorOptions.Section))
    .ValidateDataAnnotations()
    .ValidateOnStart();

var connectionString = builder.Configuration.GetConnectionString("Vigil")
    ?? throw new InvalidOperationException("ConnectionStrings__Vigil is required");
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
builder.Services.AddSingleton(_ => ContractValidator.Load());
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<Migrator>();
builder.Services.AddSingleton<IncidentStore>();
builder.Services.AddSingleton<PostgresCheckpointStore>();

builder.Services.AddHttpClient(AgentDirectory.RcaAgent, c => c.Timeout = TimeSpan.FromSeconds(30));
builder.Services.AddHttpClient(AgentDirectory.DlqAgent, c => c.Timeout = TimeSpan.FromSeconds(30));
builder.Services.AddSingleton<IAgentDirectory, AgentDirectory>();
builder.Services.AddSingleton<IncidentWorkflowFactory>();

// Phase 4: policy + the deterministic executor (the only writer to the platform).
builder.Services.AddSingleton<RemediationStore>();
builder.Services.AddSingleton<ApprovalPolicy>();
builder.Services.AddSingleton<RemediationExecutor>();
builder.Services.AddHttpClient(PrometheusQuery.HttpClientName, (sp, c) =>
{
    c.BaseAddress = sp.GetRequiredService<IOptions<OrchestratorOptions>>().Value.PrometheusUrl;
    c.Timeout = TimeSpan.FromSeconds(15);
});
builder.Services.AddSingleton<IMetricQuery>(sp => new PrometheusQuery(sp.GetRequiredService<IHttpClientFactory>().CreateClient(PrometheusQuery.HttpClientName)));
builder.Services.AddHttpClient(DockerAdapter.HttpClientName, (sp, c) =>
{
    c.BaseAddress = sp.GetRequiredService<IOptions<OrchestratorOptions>>().Value.DockerProxyUrl;
    c.Timeout = TimeSpan.FromSeconds(60); // a restart waits for the container to stop (t=10) and start
});
builder.Services.AddSingleton<IClusterAdapter>(sp =>
    sp.GetRequiredService<IOptions<OrchestratorOptions>>().Value.ExecutorAdapter switch
    {
        "docker" => new DockerAdapter(sp.GetRequiredService<IHttpClientFactory>().CreateClient(DockerAdapter.HttpClientName), sp.GetRequiredService<IOptions<OrchestratorOptions>>()),
        "none" => new NoClusterAdapter(),
        var other => throw new InvalidOperationException($"Orchestrator__ExecutorAdapter must be 'docker' or 'none', not '{other}'"),
    });

// Phase 5: DLQ skill (watcher, replay ledger, Kafka replays, consumer schemas from the registry).
builder.Services.AddSingleton<DlqStore>();
builder.Services.AddSingleton<IDlqKafka, DlqKafka>();
builder.Services.AddHttpClient(ApicurioSchemaSource.HttpClientName, (sp, c) =>
{
    c.BaseAddress = sp.GetRequiredService<IOptions<OrchestratorOptions>>().Value.ApicurioUrl;
    c.Timeout = TimeSpan.FromSeconds(15);
});
builder.Services.AddSingleton<IConsumerSchemaSource>(sp => new ApicurioSchemaSource(sp.GetRequiredService<IHttpClientFactory>().CreateClient(ApicurioSchemaSource.HttpClientName)));

// Order matters: migrations finish before the workers start.
builder.Services.AddHostedService<MigrationHostedService>();
builder.Services.AddSingleton<IncidentRunner>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<IncidentRunner>());
builder.Services.AddHostedService<SignalConsumer>();
builder.Services.AddHostedService<DecisionConsumer>();
builder.Services.AddHostedService<OutboxPublisher>();
builder.Services.AddSingleton<DlqWatcher>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<DlqWatcher>());

builder.Services.AddHealthChecks().AddCheck<PostgresHealthCheck>("postgres", tags: [ServiceDefaultsExtensions.ReadyTag]);

var app = builder.Build();
app.MapVigilHealth();
app.MapAlertmanagerWebhook();
app.MapIncidentEndpoints();
app.Run();

/// <summary>Entry point; public so integration tests can host it via WebApplicationFactory.</summary>
public partial class Program;
