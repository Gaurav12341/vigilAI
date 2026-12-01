using Confluent.Kafka;
using Npgsql;
using Shopflow.Api;
using Shopflow.Config;
using Shopflow.Data;
using Shopflow.Faults;
using Shopflow.Messaging;
using Shopflow.Telemetry;
using Vigil.ServiceDefaults;

var builder = WebApplication.CreateBuilder(args);

builder.AddVigilServiceDefaults("shopflow", new VigilServiceOptions
{
    ServiceNamespace = "shopflow",
    ActivitySources = [KafkaTracing.SourceName],
    Meters = [ShopflowMetrics.MeterName, "Npgsql"],
    UntracedPathPrefixes = ["/health", FaultEndpoints.Prefix],
    ConfigureTracing = t => t.AddNpgsql(),
});

builder.Services.AddSingleton<FaultRegistry>();
builder.Services.AddSingleton<RuntimeConfig>();
builder.Services.AddSingleton<ShopflowMetrics>();
builder.Services.AddSingleton<DataSourceProvider>();
builder.Services.AddScoped<OrderRepository>();
builder.Services.AddSingleton<IProducer<string, byte[]>>(sp => new ProducerBuilder<string, byte[]>(new ProducerConfig
{
    BootstrapServers = sp.GetRequiredService<IConfiguration>()["KAFKA_BOOTSTRAP"] ?? "localhost:9092",
    Acks = Acks.All,
    EnableIdempotence = true,
    LingerMs = 5,
}).Build());
builder.Services.AddSingleton<OrderEventPublisher>();
builder.Services.AddHostedService<FulfillmentConsumer>();
builder.Services.AddHealthChecks().AddCheck<DatabaseHealthCheck>("postgres", tags: [ServiceDefaultsExtensions.ReadyTag]);

var app = builder.Build();

// Faults can be pre-enabled at startup, e.g. SHOPFLOW_FAULTS=slow_query,n_plus_one.
var registry = app.Services.GetRequiredService<FaultRegistry>();
_ = app.Services.GetRequiredService<RuntimeConfig>(); // subscribes to fault changes before any are set
foreach (var name in (app.Configuration["SHOPFLOW_FAULTS"] ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
{
    registry.Set(FaultRegistry.TryParseWireName(name, out var kind) ? kind : throw new InvalidOperationException($"Unknown fault '{name}'"), true);
}

await DbInitializer.InitializeAsync(
    app.Configuration.GetConnectionString("Shopflow") ?? throw new InvalidOperationException("ConnectionStrings:Shopflow is required."),
    app.Logger,
    app.Lifetime.ApplicationStopping);

app.MapVigilHealth();
app.MapFaultEndpoints();
app.MapConfigEndpoints();
app.MapOrderEndpoints();
await app.RunAsync();

/// <summary>Entry point; public for WebApplicationFactory-based tests.</summary>
public partial class Program;
