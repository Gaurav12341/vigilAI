using System.Collections.Concurrent;
using Npgsql;
using Shopflow.Config;

namespace Shopflow.Data;

/// <summary>
/// Hands out the NpgsqlDataSource for the current pool size: the live DB_POOL_SIZE from
/// <see cref="RuntimeConfig"/> (environment value by default; the bad_pool_size fault deploys a
/// bad one, and apply_config changes it). DB_POOL_SIZE is the knob perf-agent tunes (Phase 6).
/// </summary>
public sealed class DataSourceProvider(IConfiguration config, RuntimeConfig runtime) : IAsyncDisposable
{
    private readonly ConcurrentDictionary<int, NpgsqlDataSource> _sources = new();
    private readonly string _connectionString = config.GetConnectionString("Shopflow")
        ?? throw new InvalidOperationException("ConnectionStrings:Shopflow is required.");

    public int ConfiguredPoolSize => runtime.Default(RuntimeConfig.DbPoolSize);

    public int CurrentPoolSize => runtime.Get(RuntimeConfig.DbPoolSize);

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
