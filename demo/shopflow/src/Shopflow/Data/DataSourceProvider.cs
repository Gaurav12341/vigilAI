using System.Collections.Concurrent;
using Npgsql;
using Shopflow.Faults;

namespace Shopflow.Data;

/// <summary>
/// Hands out the NpgsqlDataSource for the current pool size. Normally the configured pool
/// (DB_POOL_SIZE, default 20); with the bad_pool_size fault, a pool capped at <c>size</c>.
/// DB_POOL_SIZE is also the knob perf-agent tunes in Phase 6.
/// </summary>
public sealed class DataSourceProvider(IConfiguration config, FaultRegistry faults) : IAsyncDisposable
{
    private readonly ConcurrentDictionary<int, NpgsqlDataSource> _sources = new();
    private readonly string _connectionString = config.GetConnectionString("Shopflow")
        ?? throw new InvalidOperationException("ConnectionStrings:Shopflow is required.");

    public int ConfiguredPoolSize { get; } = config.GetValue("DB_POOL_SIZE", 20);

    public int CurrentPoolSize =>
        faults.IsEnabled(FaultKind.BadPoolSize) ? faults.GetInt(FaultKind.BadPoolSize, "size") : ConfiguredPoolSize;

    public NpgsqlDataSource Current => For(CurrentPoolSize);

    public NpgsqlDataSource For(int poolSize) => _sources.GetOrAdd(poolSize, size =>
    {
        var csb = new NpgsqlConnectionStringBuilder(_connectionString)
        {
            MaxPoolSize = size,
            MinPoolSize = 0,
            // Seconds to wait for a pooled connection before failing the request.
            Timeout = 5,
            // No Kerberos here; skip the GSSAPI probe (libgssapi is absent in chiseled images).
            GssEncryptionMode = GssEncryptionMode.Disable,
        };
        return new NpgsqlDataSourceBuilder(csb.ConnectionString).Build();
    });

    public async ValueTask DisposeAsync()
    {
        foreach (var source in _sources.Values)
        {
            await source.DisposeAsync().ConfigureAwait(false);
        }
    }
}
