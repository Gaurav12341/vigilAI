using System.Globalization;
using System.Reflection;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace Vigil.ServiceDefaults;

/// <summary>Options for <see cref="ServiceDefaultsExtensions.AddVigilServiceDefaults{TBuilder}"/>.</summary>
public sealed class VigilServiceOptions
{
    /// <summary>OTel <c>service.namespace</c> ("vigil" for platform services, "shopflow" for the demo app).</summary>
    public string ServiceNamespace { get; init; } = "vigil";

    /// <summary>Extra <see cref="System.Diagnostics.ActivitySource"/> names to trace.</summary>
    public IReadOnlyList<string> ActivitySources { get; init; } = [];

    /// <summary>Extra <see cref="System.Diagnostics.Metrics.Meter"/> names to export.</summary>
    public IReadOnlyList<string> Meters { get; init; } = [];

    /// <summary>Request paths (prefix match) never traced, e.g. health probes and admin endpoints.</summary>
    public IReadOnlyList<string> UntracedPathPrefixes { get; init; } = ["/health"];

    /// <summary>Hook for extra tracing instrumentation (e.g. Npgsql).</summary>
    public Action<TracerProviderBuilder>? ConfigureTracing { get; init; }

    /// <summary>Hook for extra metrics instrumentation.</summary>
    public Action<MeterProviderBuilder>? ConfigureMetrics { get; init; }
}

/// <summary>Host wiring shared by every Vigil .NET service (CLAUDE.md §14).</summary>
public static class ServiceDefaultsExtensions
{
    /// <summary>Health checks tagged with this are evaluated by <c>/health/ready</c>.</summary>
    public const string ReadyTag = "ready";

    public static TBuilder AddVigilServiceDefaults<TBuilder>(this TBuilder builder, string serviceName, VigilServiceOptions? options = null)
        where TBuilder : IHostApplicationBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        options ??= new VigilServiceOptions();

        builder.Logging.ClearProviders();
        builder.Logging.AddJsonConsole(o =>
        {
            o.UseUtcTimestamp = true;
            o.TimestampFormat = "yyyy-MM-ddTHH:mm:ss.fffZ";
            o.IncludeScopes = true;
        });
        // Per-request framework logs ("Request starting PUT /admin/...") are noise and would leak
        // demo-harness activity into Loki; keep framework logging at Warning.
        builder.Logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);

        builder.AddVigilOpenTelemetry(serviceName, options);

        builder.Services.AddHealthChecks();

        var shutdownSeconds = int.TryParse(
            builder.Configuration["SHUTDOWN_TIMEOUT_SECONDS"], NumberStyles.Integer, CultureInfo.InvariantCulture, out var s) ? s : 20;
        builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(shutdownSeconds));

        builder.Services.AddSingleton(new ServiceIdentity(serviceName));
        return builder;
    }

    /// <summary>
    /// Traces, metrics and logs via OpenTelemetry. Export is OTLP and enabled only when
    /// <c>OTEL_EXPORTER_OTLP_ENDPOINT</c> is set (standard OTel env vars configure the rest),
    /// so tests and local runs without a collector stay quiet.
    /// </summary>
    private static void AddVigilOpenTelemetry(this IHostApplicationBuilder builder, string serviceName, VigilServiceOptions options)
    {
        var version = Assembly.GetEntryAssembly()?.GetName().Version?.ToString() ?? "0.0.0";
        var environment = builder.Configuration["DEPLOYMENT_ENVIRONMENT"] ?? builder.Environment.EnvironmentName.ToLowerInvariant();

        var otel = builder.Services.AddOpenTelemetry()
            .ConfigureResource(r => r
                .AddService(serviceName, serviceNamespace: options.ServiceNamespace, serviceVersion: version)
                .AddAttributes([new("deployment.environment.name", environment)]))
            .WithTracing(t =>
            {
                t.AddAspNetCoreInstrumentation(o =>
                        o.Filter = ctx => !options.UntracedPathPrefixes.Any(p => ctx.Request.Path.StartsWithSegments(p, StringComparison.OrdinalIgnoreCase)))
                    .AddHttpClientInstrumentation()
                    .AddSource([.. options.ActivitySources]);
                options.ConfigureTracing?.Invoke(t);
            })
            .WithMetrics(m =>
            {
                m.AddAspNetCoreInstrumentation()
                    .AddHttpClientInstrumentation()
                    .AddRuntimeInstrumentation()
                    .AddMeter([.. options.Meters]);
                options.ConfigureMetrics?.Invoke(m);
            })
            .WithLogging();

        if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]))
        {
            otel.UseOtlpExporter();
        }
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
        }).DisableHttpMetrics();
        app.MapHealthChecks("/health/ready", new HealthCheckOptions
        {
            Predicate = r => r.Tags.Contains(ReadyTag),
            ResponseWriter = (ctx, report) => WriteAsync(ctx, report, service, "ready"),
        }).DisableHttpMetrics();
        return app;
    }

    private static Task WriteAsync(HttpContext ctx, HealthReport report, string service, string probe)
    {
        ctx.Response.ContentType = "application/json";
        var status = report.Status == HealthStatus.Healthy ? probe : $"not_{probe}";
        return ctx.Response.WriteAsync(JsonSerializer.Serialize(new { status, service }));
    }
}

/// <summary>The logical service name, used in health responses and telemetry.</summary>
public sealed record ServiceIdentity(string Name);
