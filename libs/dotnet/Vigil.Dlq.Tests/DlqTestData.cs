#if SHOPFLOW_ALIAS
extern alias shopflow;
#endif
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
#if SHOPFLOW_ALIAS
using shopflow::Shopflow.Messaging;
#else
using Shopflow.Messaging;
#endif
using Vigil.Contracts;

namespace Vigil.Dlq.Tests;

/// <summary>
/// Dead-lettered messages exactly as shopflow produces them: payload variants mirror
/// <c>OrderEventPublisher.Poison</c>, and the error headers come from shopflow's real parser.
/// </summary>
internal static class DlqTestData
{
    public static string SchemaPath => Path.Combine(AppContext.BaseDirectory, "order-placed.v1.schema.json");

    public static Task<ConsumerSchema> SchemaAsync() => ConsumerSchema.FromJsonAsync(File.ReadAllText(SchemaPath));

    public static JsonObject ValidOrder(int seed)
    {
        var evt = new OrderPlaced
        {
            OrderId = new Guid(seed, 0, 0, [1, 2, 3, 4, 5, 6, 7, 8]),
            CustomerId = 1 + seed % 50,
            Items =
            [
                new OrderPlacedItem { Sku = "SKU-" + (100 + seed).ToString(CultureInfo.InvariantCulture), Quantity = 1 + seed % 3, UnitPrice = 9.99m },
                new OrderPlacedItem { Sku = "SKU-7", Quantity = 2, UnitPrice = 1.5m },
            ],
            Total = 12.99m + seed,
            PlacedAt = new DateTimeOffset(2026, 11, 30, 10, 0, 0, TimeSpan.Zero).AddSeconds(seed),
        };
        return JsonSerializer.SerializeToNode(evt, OrderPlacedSerializer.Options)!.AsObject();
    }

    /// <summary>shopflow's schema_drift poison: customerId and unitPrice in snake_case.</summary>
    public static string Drifted(int seed)
    {
        var node = ValidOrder(seed);
        Rename(node, "customerId", "customer_id");
        foreach (var item in node["items"]!.AsArray())
        {
            Rename(item!.AsObject(), "unitPrice", "unit_price");
        }

        return node.ToJsonString();
    }

    /// <summary>shopflow's invalid_payload poison: a negative quantity.</summary>
    public static string Invalid(int seed)
    {
        var node = ValidOrder(seed);
        node["items"]![0]!["quantity"] = -1;
        return node.ToJsonString();
    }

    public static string Valid(int seed) => ValidOrder(seed).ToJsonString();

    /// <summary>A DLQ record with the x-* headers shopflow's FulfillmentConsumer writes.</summary>
    public static DlqMessage DeadLetter(long offset, string payload, string? errorType = null, string? errorMessage = null)
    {
        if (errorType is null)
        {
            try
            {
                OrderPlacedSerializer.Parse(System.Text.Encoding.UTF8.GetBytes(payload));
                throw new InvalidOperationException("payload is valid; pass errorType/errorMessage explicitly");
            }
            catch (InvalidMessageException e)
            {
                errorType = e.ErrorType;
                errorMessage = e.Message;
            }
        }

        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["traceparent"] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            [DlqHeaders.ErrorType] = errorType,
            [DlqHeaders.ErrorMessage] = errorMessage ?? string.Empty,
            [DlqHeaders.OriginalTopic] = OrderPlacedSerializer.Topic,
            ["x-original-partition"] = "1",
            ["x-original-offset"] = (5000 + offset).ToString(CultureInfo.InvariantCulture),
            ["x-consumer-group"] = "shopflow-fulfillment",
            [DlqHeaders.FailedAt] = "2026-11-30T10:00:00.0000000+00:00",
        };
        return new DlqMessage(0, offset, Guid.NewGuid().ToString(), headers, payload);
    }

    public static DlqFix DriftFix(string signature) => new()
    {
        FixId = "fix-1",
        Topic = OrderPlacedSerializer.DlqTopic,
        Classification = DlqClassification.SchemaDrift,
        ErrorSignature = signature,
        MessageCount = 10,
        FixType = DlqFixFixType.JsonTransform,
        Transform =
        [
            new TransformOp { Op = TransformOpOp.Rename, Path = "/customer_id", To = "/customerId" },
            new TransformOp { Op = TransformOpOp.Rename, Path = "/items/*/unit_price", To = "/items/*/unitPrice" },
        ],
        Validation = new DlqFixValidation { SampleSize = 10, Passed = 10, Failed = 0 },
    };

    private static void Rename(JsonObject obj, string from, string to)
    {
        var value = obj[from];
        obj.Remove(from);
        obj[to] = value;
    }
}
