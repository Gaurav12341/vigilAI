using Vigil.Dlq;

namespace Vigil.Orchestrator.Dlq;

/// <summary>Where the executor gets the consumer schema it re-validates every replay against.</summary>
public interface IConsumerSchemaSource
{
    Task<ConsumerSchema> GetAsync(string group, string artifactId, CancellationToken ct);
}

/// <summary>Latest version of a JSON Schema artifact in Apicurio Registry (v3 REST API).</summary>
public sealed class ApicurioSchemaSource(HttpClient http) : IConsumerSchemaSource
{
    public const string HttpClientName = "apicurio";

    public async Task<ConsumerSchema> GetAsync(string group, string artifactId, CancellationToken ct)
    {
        var path = $"/apis/registry/v3/groups/{Uri.EscapeDataString(group)}/artifacts/{Uri.EscapeDataString(artifactId)}/versions/branch=latest/content";
        var json = await http.GetStringAsync(new Uri(path, UriKind.Relative), ct);
        return await ConsumerSchema.FromJsonAsync(json, ct);
    }
}
