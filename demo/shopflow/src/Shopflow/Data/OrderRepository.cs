using Npgsql;
using Shopflow.Faults;

namespace Shopflow.Data;

public sealed record OrderItem(string Sku, int Quantity, decimal UnitPrice);

public sealed record Order(Guid Id, int CustomerId, string Status, decimal Total, DateTimeOffset CreatedAt, IReadOnlyList<OrderItem> Items);

public sealed class OrderRepository(DataSourceProvider db, FaultRegistry faults)
{
    private const string OrderColumns = "o.id, o.customer_id, o.status, o.total, o.created_at";

    public async Task<Order> CreateAsync(int customerId, IReadOnlyList<OrderItem> items, CancellationToken ct)
    {
        var id = Guid.NewGuid();
        var total = items.Sum(i => i.UnitPrice * i.Quantity);

        await using var conn = await db.Current.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (var cmd = new NpgsqlCommand(
            "INSERT INTO orders (id, customer_id, status, total) VALUES (@id, @customer, 'PLACED', @total)", conn, tx))
        {
            cmd.Parameters.AddWithValue("id", id);
            cmd.Parameters.AddWithValue("customer", customerId);
            cmd.Parameters.AddWithValue("total", total);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        var batch = new NpgsqlBatch(conn, tx);
        await using (batch.ConfigureAwait(false))
        {
            foreach (var item in items)
            {
                var bc = new NpgsqlBatchCommand("INSERT INTO order_items (order_id, sku, quantity, unit_price) VALUES (@o, @s, @q, @p)");
                bc.Parameters.AddWithValue("o", id);
                bc.Parameters.AddWithValue("s", item.Sku);
                bc.Parameters.AddWithValue("q", item.Quantity);
                bc.Parameters.AddWithValue("p", item.UnitPrice);
                batch.BatchCommands.Add(bc);
            }

            await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return new Order(id, customerId, "PLACED", total, DateTimeOffset.UtcNow, items);
    }

    public async Task<Order?> GetAsync(Guid id, CancellationToken ct)
    {
        // slow_query: the lookup statement carries a deterministic server-side delay, so the
        // slow span is in the database (visible in traces), not in application code.
        var slow = faults.IsEnabled(FaultKind.SlowQuery);
        var sql = slow
            ? $"WITH lookup_delay AS (SELECT pg_sleep(@delay)) SELECT {OrderColumns} FROM orders o, lookup_delay WHERE o.id = @id"
            : $"SELECT {OrderColumns} FROM orders o WHERE o.id = @id";

        await using var conn = await db.Current.OpenConnectionAsync(ct).ConfigureAwait(false);
        Order? order;
        await using (var cmd = new NpgsqlCommand(sql, conn))
        {
            cmd.Parameters.AddWithValue("id", id);
            if (slow)
            {
                cmd.Parameters.AddWithValue("delay", faults.GetInt(FaultKind.SlowQuery, "delayMs") / 1000.0);
            }

            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            order = await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadOrder(reader, []) : null;
        }

        return order is null ? null : order with { Items = await GetItemsAsync(conn, id, ct).ConfigureAwait(false) };
    }

    public async Task<IReadOnlyList<Order>> ListForCustomerAsync(int customerId, CancellationToken ct)
    {
        await using var conn = await db.Current.OpenConnectionAsync(ct).ConfigureAwait(false);
        return faults.IsEnabled(FaultKind.NPlusOne)
            ? await ListNPlusOneAsync(conn, customerId, ct).ConfigureAwait(false)
            : await ListJoinedAsync(conn, customerId, ct).ConfigureAwait(false);
    }

    /// <summary>Correct path: one round trip.</summary>
    private static async Task<IReadOnlyList<Order>> ListJoinedAsync(NpgsqlConnection conn, int customerId, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            $"""
             SELECT {OrderColumns}, i.sku, i.quantity, i.unit_price
             FROM orders o LEFT JOIN order_items i ON i.order_id = o.id
             WHERE o.customer_id = @c ORDER BY o.created_at DESC, i.id
             """, conn);
        cmd.Parameters.AddWithValue("c", customerId);
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

        var orders = new List<Order>();
        var items = new Dictionary<Guid, List<OrderItem>>();
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var id = reader.GetGuid(0);
            if (!items.TryGetValue(id, out var list))
            {
                list = [];
                items[id] = list;
                orders.Add(ReadOrder(reader, list));
            }

            if (!reader.IsDBNull(5))
            {
                list.Add(new OrderItem(reader.GetString(5), reader.GetInt32(6), reader.GetDecimal(7)));
            }
        }

        return orders;
    }

    /// <summary>n_plus_one path: one query for orders, then one more per order.</summary>
    private static async Task<IReadOnlyList<Order>> ListNPlusOneAsync(NpgsqlConnection conn, int customerId, CancellationToken ct)
    {
        var orders = new List<Order>();
        await using (var cmd = new NpgsqlCommand(
            $"SELECT {OrderColumns} FROM orders o WHERE o.customer_id = @c ORDER BY o.created_at DESC", conn))
        {
            cmd.Parameters.AddWithValue("c", customerId);
            await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                orders.Add(ReadOrder(reader, []));
            }
        }

        for (var i = 0; i < orders.Count; i++)
        {
            orders[i] = orders[i] with { Items = await GetItemsAsync(conn, orders[i].Id, ct).ConfigureAwait(false) };
        }

        return orders;
    }

    public async Task<bool> MarkFulfilledAsync(Guid id, CancellationToken ct)
    {
        await using var conn = await db.Current.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand("UPDATE orders SET status = 'FULFILLED' WHERE id = @id AND status <> 'FULFILLED'", conn);
        cmd.Parameters.AddWithValue("id", id);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false) == 1;
    }

    private static async Task<IReadOnlyList<OrderItem>> GetItemsAsync(NpgsqlConnection conn, Guid orderId, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT sku, quantity, unit_price FROM order_items WHERE order_id = @o ORDER BY id", conn);
        cmd.Parameters.AddWithValue("o", orderId);
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var items = new List<OrderItem>();
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            items.Add(new OrderItem(reader.GetString(0), reader.GetInt32(1), reader.GetDecimal(2)));
        }

        return items;
    }

    private static Order ReadOrder(NpgsqlDataReader r, IReadOnlyList<OrderItem> items) =>
        new(r.GetGuid(0), r.GetInt32(1), r.GetString(2), r.GetDecimal(3), r.GetFieldValue<DateTimeOffset>(4), items);
}
