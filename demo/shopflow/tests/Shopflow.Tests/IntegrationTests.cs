using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Shopflow.Data;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace Shopflow.Tests;

/// <summary>Real Postgres 18 + Kafka 4.4 via Testcontainers; shared by the integration tests.</summary>
public sealed class ShopflowFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:18.7-alpine").Build();
    private readonly KafkaContainer _kafka = new KafkaBuilder("apache/kafka:4.4.0").Build();

    public WebApplicationFactory<Program> Factory { get; private set; } = null!;

    public string KafkaBootstrap => _kafka.GetBootstrapAddress();

    public async ValueTask InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());

        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = KafkaBootstrap }).Build())
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification { Name = "shopflow.orders.v1", NumPartitions = 1, ReplicationFactor = 1 },
                new TopicSpecification { Name = "shopflow.orders.dlq", NumPartitions = 1, ReplicationFactor = 1 },
            ]);
        }

        var connectionString = _postgres.GetConnectionString().Replace("Database=postgres", "Database=shopflow", StringComparison.Ordinal);
        Factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Shopflow", connectionString);
            b.UseSetting("KAFKA_BOOTSTRAP", KafkaBootstrap);
        });
        _ = Factory.Server; // start the host (runs DB init + seed)
    }

    public async ValueTask DisposeAsync()
    {
        await Factory.DisposeAsync();
        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}

[CollectionDefinition(nameof(ShopflowIntegration))]
public sealed class ShopflowIntegration : ICollectionFixture<ShopflowFixture>;

[Collection(nameof(ShopflowIntegration))]
public sealed class IntegrationTests(ShopflowFixture fixture) : IAsyncLifetime
{
    private readonly HttpClient _client = fixture.Factory.CreateClient();
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => (await _client.DeleteAsync(new Uri("/admin/faults", UriKind.Relative), Ct)).EnsureSuccessStatusCode();

    public ValueTask DisposeAsync()
    {
        _client.Dispose();
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task PlacedOrderIsPublishedAndFulfilled()
    {
        var order = await PlaceOrderAsync();

        var status = await PollAsync(async () => (await GetOrderAsync(order.Id))?.Status, s => s == "FULFILLED", TimeSpan.FromSeconds(60));
        Assert.Equal("FULFILLED", status);
    }

    [Fact]
    public async Task PoisonMessageLandsInDlqWithErrorHeaders()
    {
        await SetFaultAsync("poison_message", new() { ["variant"] = "schema_drift" });
        var order = await PlaceOrderAsync();

        var found = FindInDlq(order.Id);

        Assert.NotNull(found);
        string Header(string k) => Encoding.UTF8.GetString(found.Message.Headers.GetLastBytes(k));
        Assert.Equal("deserialization", Header("x-error-type"));
        Assert.Equal("shopflow.orders.v1", Header("x-original-topic"));
        Assert.Contains("customer_id", Encoding.UTF8.GetString(found.Message.Value), StringComparison.Ordinal);
        Assert.Equal("PLACED", (await GetOrderAsync(order.Id))!.Status); // never fulfilled
    }

    [Fact]
    public async Task DownstreamTimeoutsAreDeadLetteredAfterTheConfiguredAttempts()
    {
        await SetFaultAsync("slow_downstream", new() { ["delayMs"] = "300", ["timeoutMs"] = "50", ["attempts"] = "2" });
        var order = await PlaceOrderAsync();

        var found = FindInDlq(order.Id);

        Assert.NotNull(found);
        Assert.Equal("downstream_timeout", Encoding.UTF8.GetString(found.Message.Headers.GetLastBytes("x-error-type")));
        Assert.Equal("warehouse reservation call timed out after 50 ms (2 attempts)", Encoding.UTF8.GetString(found.Message.Headers.GetLastBytes("x-error-message")));
        Assert.Equal("PLACED", (await GetOrderAsync(order.Id))!.Status);
    }

    [Fact]
    public async Task AConsumerBugIsDeadLetteredAsAProcessingError()
    {
        await SetFaultAsync("consumer_bug", new() { ["everyNth"] = "1" });
        var order = await PlaceOrderAsync();

        var found = FindInDlq(order.Id);

        Assert.NotNull(found);
        Assert.Equal("processing", Encoding.UTF8.GetString(found.Message.Headers.GetLastBytes("x-error-type")));
        Assert.StartsWith("NullReferenceException:", Encoding.UTF8.GetString(found.Message.Headers.GetLastBytes("x-error-message")), StringComparison.Ordinal);
        Assert.Equal("PLACED", (await GetOrderAsync(order.Id))!.Status);
    }

    [Fact]
    public async Task SlowQueryAddsDatabaseLatency()
    {
        var order = await PlaceOrderAsync();
        await SetFaultAsync("slow_query", new() { ["delayMs"] = "700" });

        var sw = Stopwatch.StartNew();
        Assert.NotNull(await GetOrderAsync(order.Id));
        Assert.True(sw.ElapsedMilliseconds >= 700, $"lookup took {sw.ElapsedMilliseconds} ms");
    }

    [Fact]
    public async Task NPlusOneReturnsSameDataAsJoinedQuery()
    {
        // A customer no other test writes to, so it has exactly the seeded orders whatever the test order.
        var uri = new Uri($"/customers/{ReadOnlyCustomerId}/orders", UriKind.Relative);
        var joined = await _client.GetFromJsonAsync<List<Order>>(uri, Ct);
        await SetFaultAsync("n_plus_one", []);
        var nPlusOne = await _client.GetFromJsonAsync<List<Order>>(uri, Ct);

        Assert.NotNull(joined);
        Assert.NotNull(nPlusOne);
        Assert.Equal(DbInitializer.OrdersPerCustomer, nPlusOne.Count);
        Assert.Equal(joined.Select(o => (o.Id, o.Items.Count)), nPlusOne.Select(o => (o.Id, o.Items.Count)));
    }

    [Fact]
    public async Task BadPoolSizeDeploysABadValueThatApplyConfigFixes()
    {
        var db = fixture.Factory.Services.GetRequiredService<DataSourceProvider>();
        Assert.Equal(db.ConfiguredPoolSize, db.CurrentPoolSize);

        await SetFaultAsync("bad_pool_size", new() { ["size"] = "2" });
        Assert.Equal(2, db.CurrentPoolSize);
        Assert.Equal(2, (await _client.GetFromJsonAsync<Dictionary<string, int>>("/admin/config", Ct))!["DB_POOL_SIZE"]);

        // What the executor's apply_config does in the lite profile: the fault stays "on", the pool is fixed.
        using var put = await _client.PutAsJsonAsync("/admin/config/DB_POOL_SIZE", new { value = "24" }, Ct);
        put.EnsureSuccessStatusCode();
        Assert.Equal(24, db.CurrentPoolSize);

        // Requests still work on the resized pool.
        using var listed = await _client.GetAsync(new Uri($"/customers/{ReadOnlyCustomerId}/orders", UriKind.Relative), Ct);
        listed.EnsureSuccessStatusCode();
    }

    [Fact]
    public async Task ConfigApiRejectsUnknownKeysAndOutOfBoundValues()
    {
        using var unknown = await _client.PutAsJsonAsync("/admin/config/MAX_THREADS", new { value = "4" }, Ct);
        Assert.Equal(HttpStatusCode.BadRequest, unknown.StatusCode);
        using var tooBig = await _client.PutAsJsonAsync("/admin/config/DB_POOL_SIZE", new { value = "5000" }, Ct);
        Assert.Equal(HttpStatusCode.BadRequest, tooBig.StatusCode);
        using var notNumber = await _client.PutAsJsonAsync("/admin/config/DB_POOL_SIZE", new { value = "-3" }, Ct);
        Assert.Equal(HttpStatusCode.BadRequest, notNumber.StatusCode);
    }

    [Fact]
    public async Task AdminApiRejectsUnknownFaultsAndParams()
    {
        using var unknown = await _client.PutAsJsonAsync("/admin/faults/cosmic_rays", new { enabled = true }, Ct);
        Assert.Equal(HttpStatusCode.NotFound, unknown.StatusCode);
        using var badParam = await _client.PutAsJsonAsync("/admin/faults/slow_query", new { enabled = true, @params = new { bogus = "1" } }, Ct);
        Assert.Equal(HttpStatusCode.BadRequest, badParam.StatusCode);
    }

    /// <summary>Tests that place orders use this customer.</summary>
    private const int WritingCustomerId = 3;

    /// <summary>Never written to by any test.</summary>
    private const int ReadOnlyCustomerId = 250;

    private async Task<Order> PlaceOrderAsync()
    {
        using var resp = await _client.PostAsJsonAsync("/orders",
            new { customerId = WritingCustomerId, items = new[] { new { sku = "SKU-42", quantity = 2, unitPrice = 9.5m } } }, Ct);
        resp.EnsureSuccessStatusCode();
        return (await resp.Content.ReadFromJsonAsync<Order>(Ct))!;
    }

    private ConsumeResult<string, byte[]>? FindInDlq(Guid orderId)
    {
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = fixture.KafkaBootstrap,
            GroupId = $"test-{Guid.NewGuid()}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
        }).Build();
        consumer.Subscribe("shopflow.orders.dlq");
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < TimeSpan.FromSeconds(60))
        {
            var r = consumer.Consume(TimeSpan.FromSeconds(1));
            if (r?.Message.Key == orderId.ToString())
            {
                return r;
            }
        }

        return null;
    }

    private async Task<Order?> GetOrderAsync(Guid id)
    {
        using var resp = await _client.GetAsync(new Uri($"/orders/{id}", UriKind.Relative), Ct);
        return resp.StatusCode == HttpStatusCode.NotFound ? null : await resp.Content.ReadFromJsonAsync<Order>(Ct);
    }

    private async Task SetFaultAsync(string name, Dictionary<string, string> parameters)
    {
        using var resp = await _client.PutAsJsonAsync($"/admin/faults/{name}", new { enabled = true, @params = parameters }, Ct);
        resp.EnsureSuccessStatusCode();
    }

    private static async Task<T> PollAsync<T>(Func<Task<T>> probe, Func<T, bool> done, TimeSpan timeout)
    {
        var sw = Stopwatch.StartNew();
        T value = await probe();
        while (!done(value) && sw.Elapsed < timeout)
        {
            await Task.Delay(500, Ct);
            value = await probe();
        }

        return value;
    }
}
