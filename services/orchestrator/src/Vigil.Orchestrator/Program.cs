using Npgsql;
using Vigil.Orchestrator;
using Vigil.Orchestrator.Agents;
using Vigil.Orchestrator.Api;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Ingest;
using Vigil.Orchestrator.Messaging;
using Vigil.Orchestrator.Persistence;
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
builder.Services.AddSingleton<IAgentDirectory, AgentDirectory>();
builder.Services.AddSingleton<IncidentWorkflowFactory>();

// Order matters: migrations finish before the workers start.
builder.Services.AddHostedService<MigrationHostedService>();
builder.Services.AddSingleton<IncidentRunner>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<IncidentRunner>());
builder.Services.AddHostedService<SignalConsumer>();
builder.Services.AddHostedService<OutboxPublisher>();

builder.Services.AddHealthChecks().AddCheck<PostgresHealthCheck>("postgres", tags: [ServiceDefaultsExtensions.ReadyTag]);

var app = builder.Build();
app.MapVigilHealth();
app.MapAlertmanagerWebhook();
app.MapIncidentEndpoints();
app.Run();

/// <summary>Entry point; public so integration tests can host it via WebApplicationFactory.</summary>
public partial class Program;
