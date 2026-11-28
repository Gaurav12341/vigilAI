using System.Diagnostics.Metrics;

namespace Shopflow.Telemetry;

/// <summary>Business and consumer metrics. Never exports fault-flag state (see FaultRegistry).</summary>
public sealed class ShopflowMetrics : IDisposable
{
    public const string MeterName = "Shopflow";
    private readonly Meter _meter;
    private long _consumerLag;

    public ShopflowMetrics(IMeterFactory meterFactory)
    {
        _meter = meterFactory.Create(MeterName);
        OrdersPlaced = _meter.CreateCounter<long>("shopflow.orders.placed", "{order}", "Orders accepted by the API.");
        OrdersFulfilled = _meter.CreateCounter<long>("shopflow.orders.fulfilled", "{order}", "Orders processed by the fulfillment consumer.");
        DeadLettered = _meter.CreateCounter<long>("shopflow.messages.dead_lettered", "{message}", "Messages sent to the dead-letter topic.");
        _meter.CreateObservableGauge("shopflow.consumer.lag", () => Interlocked.Read(ref _consumerLag), "{message}",
            "Fulfillment consumer lag (sum over assigned partitions), from librdkafka statistics.");
    }

    public Counter<long> OrdersPlaced { get; }

    public Counter<long> OrdersFulfilled { get; }

    public Counter<long> DeadLettered { get; }

    public void SetConsumerLag(long lag) => Interlocked.Exchange(ref _consumerLag, lag);

    public void Dispose() => _meter.Dispose();
}
