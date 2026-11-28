using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Confluent.Kafka;
using Shopflow.Data;
using Shopflow.Faults;

namespace Shopflow.Messaging;

/// <summary>Publishes OrderPlaced to shopflow.orders.v1. With poison_message, emits malformed payloads.</summary>
public sealed class OrderEventPublisher(IProducer<string, byte[]> producer, FaultRegistry faults) : IDisposable
{
    public async Task PublishAsync(Order order, CancellationToken ct)
    {
        var key = order.Id.ToString();
        using var activity = KafkaTracing.StartPublish(OrderPlacedSerializer.Topic, key);

        var message = new Message<string, byte[]> { Key = key, Value = Serialize(order), Headers = [] };
        KafkaTracing.Inject(activity, message.Headers);

        var result = await producer.ProduceAsync(OrderPlacedSerializer.Topic, message, ct).ConfigureAwait(false);
        activity?.SetTag("messaging.destination.partition.id", result.Partition.Value.ToString(CultureInfo.InvariantCulture));
        activity?.SetTag("messaging.kafka.offset", result.Offset.Value);
    }

    internal byte[] Serialize(Order order)
    {
        var evt = new OrderPlaced
        {
            OrderId = order.Id,
            CustomerId = order.CustomerId,
            Items = [.. order.Items.Select(i => new OrderPlacedItem { Sku = i.Sku, Quantity = i.Quantity, UnitPrice = i.UnitPrice })],
            Total = order.Total,
            PlacedAt = order.CreatedAt,
        };

        if (faults.IsEnabled(FaultKind.PoisonMessage)
            && Random.Shared.NextDouble() < faults.GetDouble(FaultKind.PoisonMessage, "rate"))
        {
            return Poison(evt, faults.GetString(FaultKind.PoisonMessage, "variant"));
        }

        return JsonSerializer.SerializeToUtf8Bytes(evt, OrderPlacedSerializer.Options);
    }

    /// <summary>
    /// schema_drift: a "v2" producer renamed fields to snake_case (fixable by a declarative rename).
    /// invalid_payload: semantically broken data (not fixable; quarantine).
    /// </summary>
    private static byte[] Poison(OrderPlaced evt, string variant)
    {
        var node = JsonSerializer.SerializeToNode(evt, OrderPlacedSerializer.Options)!.AsObject();
        switch (variant)
        {
            case "schema_drift":
                Rename(node, "customerId", "customer_id");
                foreach (var item in node["items"]!.AsArray())
                {
                    Rename(item!.AsObject(), "unitPrice", "unit_price");
                }

                break;
            case "invalid_payload":
                node["items"]![0]!["quantity"] = -1;
                break;
            default:
                throw new InvalidOperationException($"Unknown poison variant '{variant}'.");
        }

        return JsonSerializer.SerializeToUtf8Bytes(node);
    }

    private static void Rename(JsonObject obj, string from, string to)
    {
        var value = obj[from];
        obj.Remove(from);
        obj[to] = value;
    }

    public void Dispose() => producer.Flush(TimeSpan.FromSeconds(5));
}
