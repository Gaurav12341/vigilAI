using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Vigil.Orchestrator.Agents;
using Vigil.Orchestrator.Messaging;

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

    public WebApplicationFactory<Program> Factory { get; private set; } = null!;

    public IServiceProvider Services => Factory.Services;

    public string KafkaBootstrap => _kafka.GetBootstrapAddress();

    public string ConnectionString => _postgres.GetConnectionString();

    public async ValueTask InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = KafkaBootstrap }).Build())
        {
            await admin.CreateTopicsAsync(new[] { Topics.Signals, Topics.Incidents, Topics.AgentSteps }
                .Select(t => new TopicSpecification { Name = t, NumPartitions = 3, ReplicationFactor = 1 }));
        }

        Factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Vigil", ConnectionString);
            b.UseSetting("Orchestrator:KafkaBootstrap", KafkaBootstrap);
            b.UseSetting("Orchestrator:AgentPollIntervalMs", "100");
            b.UseSetting("Orchestrator:OutboxPollIntervalMs", "50");
            b.UseSetting("Orchestrator:SignalDedupeWindowSeconds", "600");
            b.ConfigureServices(s => s.Replace(ServiceDescriptor.Singleton<IAgentDirectory>(Agent)));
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
