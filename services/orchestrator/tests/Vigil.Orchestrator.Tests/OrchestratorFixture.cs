using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Vigil.Orchestrator.Agents;
using Vigil.Orchestrator.Dlq;
using Vigil.Orchestrator.Executor;
using Vigil.Orchestrator.Messaging;
using Vigil.Orchestrator.Remediation;

namespace Vigil.Orchestrator.Tests;

/// <summary>
/// The real orchestrator host on Testcontainers Postgres 18 + Kafka 4.4, with the A2A agent
/// replaced by <see cref="FakeAgent"/>. Tests share it but each one uses its own incidents
/// (unique alert labels), so they don't depend on order.
/// </summary>
public sealed class OrchestratorFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:18.7-alpine").Build();
    private readonly KafkaContainer _kafka = new KafkaBuilder("apache/kafka:4.4.0").Build();

    public FakeAgent Agent { get; } = new();

    public FakeCluster Cluster { get; } = new();

    public FakeMetrics Metrics { get; } = new();

    /// <summary>Real Kafka replays, with crashes a test can arm.</summary>
    public ChaosDlqKafka DlqKafka { get; private set; } = null!;

    /// <summary>Each DLQ test owns one of these dead-letter topics (→ its ".v1" target).</summary>
    public static readonly string[] DlqTestTopics = ["dlqtest-a", "dlqtest-b", "dlqtest-c", "dlqtest-d"];

    /// <summary>Options the approval policy reads. AUTO_APPROVE is off unless a test turns it on (and back off).</summary>
    public OrchestratorOptions PolicyOptions { get; } = new();

    public WebApplicationFactory<Program> Factory { get; private set; } = null!;

    public IServiceProvider Services => Factory.Services;

    public string KafkaBootstrap => _kafka.GetBootstrapAddress();

    public string ConnectionString => _postgres.GetConnectionString();

    public async ValueTask InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = KafkaBootstrap }).Build())
        {
            await admin.CreateTopicsAsync(new[] { Topics.Signals, Topics.Incidents, Topics.AgentSteps, Topics.Proposals, Topics.Decisions, Topics.Actions }
                .Select(t => new TopicSpecification { Name = t, NumPartitions = 3, ReplicationFactor = 1 })
                .Concat(DlqTestTopics.SelectMany(t => new[]
                {
                    new TopicSpecification { Name = t + ".dlq", NumPartitions = 1, ReplicationFactor = 1 },
                    new TopicSpecification { Name = t + ".v1", NumPartitions = 3, ReplicationFactor = 1 },
                })));
        }

        Factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Vigil", ConnectionString);
            b.UseSetting("Orchestrator:KafkaBootstrap", KafkaBootstrap);
            b.UseSetting("Orchestrator:AgentPollIntervalMs", "100");
            b.UseSetting("Orchestrator:OutboxPollIntervalMs", "50");
            b.UseSetting("Orchestrator:SignalDedupeWindowSeconds", "600");
            b.UseSetting("Orchestrator:VerificationWindowOverrideSeconds", "1");
            // DLQ: tests drive the watcher themselves (TickAsync), one topic pair each.
            b.UseSetting("Orchestrator:DlqWatcherEnabled", "false");
            b.UseSetting("Orchestrator:DlqSettleSeconds", "0");
            b.UseSetting("Orchestrator:DlqStartFrom", "earliest");
            b.UseSetting("Orchestrator:ReplayBatchSize", "10");
            b.UseSetting("Orchestrator:ReplayBatchPauseMs", "0");
            foreach (var t in DlqTestTopics)
            {
                b.UseSetting($"Orchestrator:DlqTopics:{t}.dlq", t + ".v1");
            }
            b.ConfigureServices(s =>
            {
                s.Replace(ServiceDescriptor.Singleton<IAgentDirectory>(Agent));
                s.Replace(ServiceDescriptor.Singleton<IClusterAdapter>(Cluster));
                s.Replace(ServiceDescriptor.Singleton<IMetricQuery>(Metrics));
                s.Replace(ServiceDescriptor.Singleton(new ApprovalPolicy(Options.Create(PolicyOptions))));
                s.Replace(ServiceDescriptor.Singleton<IConsumerSchemaSource>(new FileSchemaSource()));
                s.Replace(ServiceDescriptor.Singleton<IDlqKafka>(sp => DlqKafka = new ChaosDlqKafka(ActivatorUtilities.CreateInstance<DlqKafka>(sp))));
            });
        });
        _ = Factory.Server; // start the host: migrations, consumer, outbox, runner
    }

    public async ValueTask DisposeAsync()
    {
        await Factory.DisposeAsync();
        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}

[CollectionDefinition(nameof(OrchestratorIntegration))]
public sealed class OrchestratorIntegration : ICollectionFixture<OrchestratorFixture>;
