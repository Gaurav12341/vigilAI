using Microsoft.AspNetCore.Http.HttpResults;
using Shopflow.Faults;

namespace Shopflow.Config;

public sealed record ConfigValueRequest(string Value);

/// <summary>
/// Runtime config admin API (<c>/admin/config</c>), used by Vigil's executor for apply_config in the
/// lite profile. Same rules as the fault API: excluded from traces and HTTP metrics, not logged,
/// optional shared-secret header (SHOPFLOW_ADMIN_TOKEN). Agents have no route to it.
/// </summary>
public static class ConfigEndpoints
{
    public static void MapConfigEndpoints(this WebApplication app)
    {
        var token = app.Configuration["SHOPFLOW_ADMIN_TOKEN"];
        var group = app.MapGroup($"{FaultEndpoints.Prefix}/config").DisableHttpMetrics();
        if (!string.IsNullOrEmpty(token))
        {
            group.AddEndpointFilter(async (ctx, next) =>
                ctx.HttpContext.Request.Headers["X-Admin-Token"] == token ? await next(ctx) : Results.Unauthorized());
        }

        group.MapGet("/", (RuntimeConfig config) => config.Snapshot());

        group.MapPut("/{key}", Results<Ok<IReadOnlyDictionary<string, int>>, BadRequest<string>> (string key, ConfigValueRequest request, RuntimeConfig config) =>
        {
            var error = config.TrySet(key, request.Value);
            return error is null ? TypedResults.Ok(config.Snapshot()) : TypedResults.BadRequest(error);
        });
    }
}
