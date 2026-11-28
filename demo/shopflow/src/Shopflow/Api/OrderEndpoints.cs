using Microsoft.AspNetCore.Http.HttpResults;
using Shopflow.Data;
using Shopflow.Faults;
using Shopflow.Messaging;
using Shopflow.Telemetry;

namespace Shopflow.Api;

public sealed record CreateOrderRequest(int CustomerId, IReadOnlyList<OrderItem> Items);

public static class OrderEndpoints
{
    public static void MapOrderEndpoints(this WebApplication app)
    {
        var api = app.MapGroup("/").AddEndpointFilter<MemoryLeakFilter>();

        api.MapPost("/orders", async Task<Results<Created<Order>, ValidationProblem>> (
            CreateOrderRequest request, OrderRepository orders, OrderEventPublisher events, ShopflowMetrics metrics, CancellationToken ct) =>
        {
            var errors = Validate(request);
            if (errors.Count > 0)
            {
                return TypedResults.ValidationProblem(errors);
            }

            var order = await orders.CreateAsync(request.CustomerId, request.Items, ct);
            await events.PublishAsync(order, ct);
            metrics.OrdersPlaced.Add(1);
            return TypedResults.Created($"/orders/{order.Id}", order);
        });

        api.MapGet("/orders/{id:guid}", async Task<Results<Ok<Order>, NotFound>> (Guid id, OrderRepository orders, CancellationToken ct) =>
            await orders.GetAsync(id, ct) is { } order ? TypedResults.Ok(order) : TypedResults.NotFound());

        api.MapGet("/customers/{id:int}/orders", async (int id, OrderRepository orders, CancellationToken ct) =>
            TypedResults.Ok(await orders.ListForCustomerAsync(id, ct)));
    }

    private static Dictionary<string, string[]> Validate(CreateOrderRequest r)
    {
        var errors = new Dictionary<string, string[]>();
        if (r.CustomerId is < 1 or > DbInitializer.SeedCustomers)
        {
            errors["customerId"] = [$"must be between 1 and {DbInitializer.SeedCustomers}"];
        }

        if (r.Items is not { Count: > 0 } || r.Items.Any(i => i.Quantity < 1 || i.UnitPrice < 0 || string.IsNullOrWhiteSpace(i.Sku)))
        {
            errors["items"] = ["at least one item; quantity >= 1; unitPrice >= 0; sku required"];
        }

        return errors;
    }
}

/// <summary>memory_leak: each API request retains a buffer that is never released.</summary>
public sealed class MemoryLeakFilter(FaultRegistry faults) : IEndpointFilter
{
    private static readonly List<byte[]> Leaked = [];
    private static readonly Lock Gate = new();

    internal static long LeakedBytes
    {
        get
        {
            lock (Gate)
            {
                return Leaked.Sum(b => (long)b.Length);
            }
        }
    }

    public ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        if (faults.IsEnabled(FaultKind.MemoryLeak))
        {
            var buffer = new byte[faults.GetInt(FaultKind.MemoryLeak, "bytesPerRequest")];
            Random.Shared.NextBytes(buffer); // touch the pages so they count toward the working set
            lock (Gate)
            {
                Leaked.Add(buffer);
            }
        }

        return next(context);
    }
}
