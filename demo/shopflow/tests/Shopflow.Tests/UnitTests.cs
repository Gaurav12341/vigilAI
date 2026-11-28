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
