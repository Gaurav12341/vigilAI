using Npgsql;

namespace Shopflow.Data;

/// <summary>Creates the shopflow database, schema and seed data on startup (idempotent).</summary>
public static partial class DbInitializer
{
    public const int SeedCustomers = 500;
    public const int OrdersPerCustomer = 100;

    private const string Schema = """
        CREATE TABLE IF NOT EXISTS customers (
            id          integer PRIMARY KEY,
            name        text NOT NULL,
            email       text NOT NULL
        );
        CREATE TABLE IF NOT EXISTS orders (
            id          uuid PRIMARY KEY,
            customer_id integer NOT NULL REFERENCES customers(id),
            status      text NOT NULL,
            total       numeric(12,2) NOT NULL,
            created_at  timestamptz NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS ix_orders_customer ON orders(customer_id);
        CREATE TABLE IF NOT EXISTS order_items (
            id          bigserial PRIMARY KEY,
            order_id    uuid NOT NULL REFERENCES orders(id),
            sku         text NOT NULL,
            quantity    integer NOT NULL CHECK (quantity > 0),
            unit_price  numeric(10,2) NOT NULL
        );
        CREATE INDEX IF NOT EXISTS ix_items_order ON order_items(order_id);
        """;

    private static readonly string Seed = $"""
        INSERT INTO customers (id, name, email)
        SELECT g, 'Customer ' || g, 'customer' || g || '@example.test'
        FROM generate_series(1, {SeedCustomers}) g;

        INSERT INTO orders (id, customer_id, status, total, created_at)
        SELECT gen_random_uuid(), c, 'FULFILLED', round((random() * 200 + 5)::numeric, 2),
               now() - (random() * interval '90 days')
        FROM generate_series(1, {SeedCustomers}) c, generate_series(1, {OrdersPerCustomer});

        INSERT INTO order_items (order_id, sku, quantity, unit_price)
        SELECT o.id, 'SKU-' || (1 + floor(random() * 1000))::int, 1 + floor(random() * 3)::int,
               round((random() * 60 + 1)::numeric, 2)
        FROM orders o, generate_series(1, 3);
        ANALYZE;
        """;

    public static async Task InitializeAsync(string connectionString, ILogger logger, CancellationToken ct)
    {
        var csb = new NpgsqlConnectionStringBuilder(connectionString) { GssEncryptionMode = GssEncryptionMode.Disable };
        connectionString = csb.ConnectionString;
        var database = csb.Database ?? throw new InvalidOperationException("Connection string needs Database.");

        await RetryAsync(() => EnsureDatabaseAsync(csb, database, ct), logger, ct).ConfigureAwait(false);

        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using (var schema = new NpgsqlCommand(Schema, conn))
        {
            await schema.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using var count = new NpgsqlCommand("SELECT count(*) FROM customers", conn);
        if ((long)(await count.ExecuteScalarAsync(ct).ConfigureAwait(false))! == 0)
        {
            LogSeeding(logger, SeedCustomers, SeedCustomers * OrdersPerCustomer);
            await using var seed = new NpgsqlCommand(Seed, conn) { CommandTimeout = 300 };
            await seed.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private static async Task EnsureDatabaseAsync(NpgsqlConnectionStringBuilder csb, string database, CancellationToken ct)
    {
        var admin = new NpgsqlConnectionStringBuilder(csb.ConnectionString) { Database = "postgres", Pooling = false };
        await using var conn = new NpgsqlConnection(admin.ConnectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var exists = new NpgsqlCommand("SELECT 1 FROM pg_database WHERE datname = @db", conn);
        exists.Parameters.AddWithValue("db", database);
        if (await exists.ExecuteScalarAsync(ct).ConfigureAwait(false) is null)
        {
            // Identifiers cannot be parameterised; quote it safely.
            await using var create = new NpgsqlCommand($"CREATE DATABASE \"{database.Replace("\"", "\"\"", StringComparison.Ordinal)}\"", conn);
            await create.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private static async Task RetryAsync(Func<Task> action, ILogger logger, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await action().ConfigureAwait(false);
                return;
            }
            catch (NpgsqlException e) when (attempt < 30)
            {
                LogRetry(logger, attempt, e.Message);
                await Task.Delay(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Seeding {Customers} customers and {Orders} orders")]
    private static partial void LogSeeding(ILogger logger, int customers, int orders);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Database not reachable (attempt {Attempt}): {Error}")]
    private static partial void LogRetry(ILogger logger, int attempt, string error);
}
