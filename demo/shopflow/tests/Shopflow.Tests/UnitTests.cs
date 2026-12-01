using Microsoft.Extensions.Configuration;
using Shopflow.Config;
using Shopflow.Data;
using Shopflow.Faults;
using Shopflow.Messaging;

namespace Shopflow.Tests;

public sealed class FaultRegistryTests
{
    [Theory]
    [InlineData(FaultKind.MemoryLeak, "memory_leak")]
    [InlineData(FaultKind.SlowQuery, "slow_query")]
    [InlineData(FaultKind.PoisonMessage, "poison_message")]
    [InlineData(FaultKind.NPlusOne, "n_plus_one")]
    [InlineData(FaultKind.BadPoolSize, "bad_pool_size")]
    [InlineData(FaultKind.SlowDownstream, "slow_downstream")]
    public void WireNamesRoundTrip(FaultKind kind, string wire)
    {
        Assert.Equal(wire, FaultRegistry.WireName(kind));
        Assert.True(FaultRegistry.TryParseWireName(wire, out var parsed));
        Assert.Equal(kind, parsed);
    }

    [Fact]
    public void SetMergesDefaultsAndRejectsUnknownParams()
    {
        var faults = new FaultRegistry();
        faults.Set(FaultKind.SlowQuery, true, new Dictionary<string, string> { ["delayMs"] = "1500" });

        Assert.True(faults.IsEnabled(FaultKind.SlowQuery));
        Assert.Equal(1500, faults.GetInt(FaultKind.SlowQuery, "delayMs"));
        Assert.Throws<ArgumentException>(() => faults.Set(FaultKind.SlowQuery, true, new Dictionary<string, string> { ["bogus"] = "1" }));
    }

    [Fact]
    public void ResetAllDisablesEverything()
    {
        var faults = new FaultRegistry();
        faults.Set(FaultKind.NPlusOne, true);
        faults.ResetAll();
        Assert.DoesNotContain(faults.Snapshot().Values, s => s.Enabled);
    }
}

public sealed class OrderPlacedTests
{
    private static readonly Order SampleOrder = new(
        Guid.NewGuid(), 7, "PLACED", 30m, DateTimeOffset.UtcNow, [new OrderItem("SKU-1", 2, 15m)]);

    [Fact]
    public void HealthyMessagePassesValidation()
    {
        var publisher = new OrderEventPublisher(null!, new FaultRegistry());
        var parsed = OrderPlacedSerializer.Parse(publisher.Serialize(SampleOrder));
        Assert.Equal(SampleOrder.Id, parsed.OrderId);
        Assert.Equal(15m, parsed.Items[0].UnitPrice);
    }

    [Theory]
    [InlineData("schema_drift", "deserialization")]
    [InlineData("invalid_payload", "validation")]
    public void PoisonVariantsFailWithExpectedErrorType(string variant, string expectedErrorType)
    {
        var faults = new FaultRegistry();
        faults.Set(FaultKind.PoisonMessage, true, new Dictionary<string, string> { ["variant"] = variant });
        var publisher = new OrderEventPublisher(null!, faults);

        var error = Assert.Throws<InvalidMessageException>(() => OrderPlacedSerializer.Parse(publisher.Serialize(SampleOrder)));
        Assert.Equal(expectedErrorType, error.ErrorType);
    }

    [Fact]
    public void SumLagAddsKnownPartitionLagOnly()
    {
        const string stats = """
            {"topics":{"shopflow.orders.v1":{"partitions":{
              "0":{"consumer_lag":5},"1":{"consumer_lag":-1},"2":{"consumer_lag":7},"-1":{"consumer_lag":100}}}}}
            """;
        Assert.Equal(12, FulfillmentConsumer.SumLag(stats));
    }
}

public sealed class RuntimeConfigTests
{
    private static (RuntimeConfig Config, FaultRegistry Faults) Create(int poolSize = 20)
    {
        var env = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["DB_POOL_SIZE"] = poolSize.ToString(System.Globalization.CultureInfo.InvariantCulture) }).Build();
        var faults = new FaultRegistry();
        return (new RuntimeConfig(env, faults), faults);
    }

    [Fact]
    public void StartsFromTheEnvironment()
    {
        var (config, _) = Create(12);
        Assert.Equal(12, config.Get(RuntimeConfig.DbPoolSize));
        Assert.Equal(12, config.Default(RuntimeConfig.DbPoolSize));
    }

    [Fact]
    public void BadPoolSizeFaultDeploysABadValueAndResetRestoresTheEnvironment()
    {
        var (config, faults) = Create();
        faults.Set(FaultKind.BadPoolSize, true, new Dictionary<string, string> { ["size"] = "2" });
        Assert.Equal(2, config.Get(RuntimeConfig.DbPoolSize));

        Assert.Null(config.TrySet(RuntimeConfig.DbPoolSize, "30"));
        Assert.Equal(30, config.Get(RuntimeConfig.DbPoolSize));

        faults.Set(FaultKind.BadPoolSize, false);
        Assert.Equal(20, config.Get(RuntimeConfig.DbPoolSize));

        faults.Set(FaultKind.BadPoolSize, true);
        faults.ResetAll();
        Assert.Equal(20, config.Get(RuntimeConfig.DbPoolSize));
    }

    [Theory]
    [InlineData("UNKNOWN", "5")]
    [InlineData("DB_POOL_SIZE", "0")]
    [InlineData("DB_POOL_SIZE", "201")]
    [InlineData("DB_POOL_SIZE", "ten")]
    [InlineData("DB_POOL_SIZE", "+5")]
    public void RejectsUnknownKeysAndOutOfBoundValues(string key, string value)
    {
        var (config, _) = Create();
        Assert.NotNull(config.TrySet(key, value));
        Assert.Equal(20, config.Get(RuntimeConfig.DbPoolSize));
    }

    [Fact]
    public void OtherFaultsDoNotTouchTheConfig()
    {
        var (config, faults) = Create();
        faults.Set(FaultKind.SlowQuery, true);
        Assert.Equal(20, config.Get(RuntimeConfig.DbPoolSize));
    }
}
