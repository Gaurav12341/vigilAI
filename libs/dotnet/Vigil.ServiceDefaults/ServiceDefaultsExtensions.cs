using System.Globalization;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Vigil.ServiceDefaults;

/// <summary>Host wiring shared by every Vigil .NET service (CLAUDE.md §14).</summary>
public static class ServiceDefaultsExtensions
{
    /// <summary>Health checks tagged with this are evaluated by <c>/health/ready</c>.</summary>
    public const string ReadyTag = "ready";

    public static TBuilder AddVigilServiceDefaults<TBuilder>(this TBuilder builder, string serviceName)
        where TBuilder : IHostApplicationBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Logging.ClearProviders();
        builder.Logging.AddJsonConsole(o =>
        {
            o.UseUtcTimestamp = true;
            o.TimestampFormat = "yyyy-MM-ddTHH:mm:ss.fffZ";
            o.IncludeScopes = true;
        });

        builder.Services.AddHealthChecks();

        var shutdownSeconds = int.TryParse(
            builder.Configuration["SHUTDOWN_TIMEOUT_SECONDS"], NumberStyles.Integer, CultureInfo.InvariantCulture, out var s) ? s : 20;
        builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(shutdownSeconds));

        builder.Services.AddSingleton(new ServiceIdentity(serviceName));
        return builder;
    }

    /// <summary>Maps <c>/health/live</c> (process up) and <c>/health/ready</c> (dependencies ready).</summary>
    public static WebApplication MapVigilHealth(this WebApplication app)
    {
        ArgumentNullException.ThrowIfNull(app);
        var service = app.Services.GetRequiredService<ServiceIdentity>().Name;

        app.MapHealthChecks("/health/live", new HealthCheckOptions
        {
            Predicate = _ => false,
            ResponseWriter = (ctx, report) => WriteAsync(ctx, report, service, "live"),
        });
        app.MapHealthChecks("/health/ready", new HealthCheckOptions
        {
            Predicate = r => r.Tags.Contains(ReadyTag),
            ResponseWriter = (ctx, report) => WriteAsync(ctx, report, service, "ready"),
        });
        return app;
    }

    private static Task WriteAsync(HttpContext ctx, HealthReport report, string service, string probe)
    {
        ctx.Response.ContentType = "application/json";
        var status = report.Status == HealthStatus.Healthy ? probe : $"not_{probe}";
        return ctx.Response.WriteAsync(JsonSerializer.Serialize(new { status, service }));
    }
}

/// <summary>The logical service name, used in health responses and (from Phase 1) telemetry.</summary>
public sealed record ServiceIdentity(string Name);
