using System.Text.Json;
using System.Text.Json.Serialization;

namespace Shopflow.Messaging;

/// <summary>Wire contract for shopflow.orders.v1 (schemas/order-placed.v1.schema.json).</summary>
public sealed record OrderPlaced
{
    public required Guid OrderId { get; init; }
    public required int CustomerId { get; init; }
    public required IReadOnlyList<OrderPlacedItem> Items { get; init; }
    public required decimal Total { get; init; }
    public required DateTimeOffset PlacedAt { get; init; }
}

public sealed record OrderPlacedItem
{
    public required string Sku { get; init; }
    public required int Quantity { get; init; }
    public required decimal UnitPrice { get; init; }
}

public static class OrderPlacedSerializer
{
    public const string Topic = "shopflow.orders.v1";
    public const string DlqTopic = "shopflow.orders.dlq";

    /// <summary>Strict: unknown or missing members fail, mirroring the JSON Schema.</summary>
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
        RespectNullableAnnotations = true,
        RespectRequiredConstructorParameters = true,
    };

    /// <summary>Parses and validates a message; throws <see cref="InvalidMessageException"/> on failure.</summary>
    public static OrderPlaced Parse(ReadOnlySpan<byte> value)
    {
        OrderPlaced? message;
        try
        {
            message = JsonSerializer.Deserialize<OrderPlaced>(value, Options);
        }
        catch (JsonException e)
        {
            throw new InvalidMessageException("deserialization", e.Message, e);
        }

        if (message is null)
        {
            throw new InvalidMessageException("deserialization", "message body is null");
        }

        if (message.CustomerId < 1)
        {
            throw new InvalidMessageException("validation", "customerId must be >= 1");
        }

        if (message.Items.Count == 0)
        {
            throw new InvalidMessageException("validation", "items must not be empty");
        }

        foreach (var item in message.Items)
        {
            if (item.Quantity < 1)
            {
                throw new InvalidMessageException("validation", $"item {item.Sku}: quantity must be >= 1 (was {item.Quantity})");
            }
        }

        return message;
    }
}

public sealed class InvalidMessageException : Exception
{
    public InvalidMessageException()
    {
    }

    public InvalidMessageException(string message)
        : base(message)
    {
    }

    public InvalidMessageException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    public InvalidMessageException(string errorType, string message, Exception? inner = null)
        : base(message, inner)
    {
        ErrorType = errorType;
    }

    /// <summary>deserialization | validation.</summary>
    public string ErrorType { get; } = "validation";
}
