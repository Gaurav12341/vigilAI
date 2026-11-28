using Microsoft.AspNetCore.Http.HttpResults;

namespace Shopflow.Faults;

public sealed record FaultRequest(bool Enabled, Dictionary<string, string>? Params);

public sealed record FaultView(string Name, bool Enabled, IReadOnlyDictionary<string, string> Params);

/// <summary>
/// Fault-injection admin API used by the eval harness and demo scripts. Excluded from traces
/// and HTTP metrics, and framework request logging is off (see ServiceDefaults), so toggles are
/// invisible to Vigil's agents. Optional shared-secret header via SHOPFLOW_ADMIN_TOKEN.
/// </summary>
public static class FaultEndpoints
{
    public const string Prefix = "/admin";

    public static void MapFaultEndpoints(this WebApplication app)
    {
        var token = app.Configuration["SHOPFLOW_ADMIN_TOKEN"];
        var group = app.MapGroup($"{Prefix}/faults").DisableHttpMetrics();
        if (!string.IsNullOrEmpty(token))
        {
            group.AddEndpointFilter(async (ctx, next) =>
                ctx.HttpContext.Request.Headers["X-Admin-Token"] == token ? await next(ctx) : Results.Unauthorized());
        }

        group.MapGet("/", (FaultRegistry faults) =>
            faults.Snapshot().Select(kv => new FaultView(FaultRegistry.WireName(kv.Key), kv.Value.Enabled, kv.Value.Params)));

        group.MapPut("/{name}", Results<Ok<FaultView>, NotFound<string>, BadRequest<string>> (string name, FaultRequest request, FaultRegistry faults) =>
        {
            if (!FaultRegistry.TryParseWireName(name, out var kind))
            {
                return TypedResults.NotFound($"Unknown fault '{name}'.");
            }

            try
            {
                faults.Set(kind, request.Enabled, request.Params);
            }
            catch (ArgumentException e)
            {
                return TypedResults.BadRequest(e.Message);
            }

            var state = faults.Get(kind);
            return TypedResults.Ok(new FaultView(name, state.Enabled, state.Params));
        });

        group.MapDelete("/", (FaultRegistry faults) =>
        {
            faults.ResetAll();
            return TypedResults.NoContent();
        });
    }
}
