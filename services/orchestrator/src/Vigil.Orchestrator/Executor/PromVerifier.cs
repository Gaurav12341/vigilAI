using System.Globalization;
using System.Text.Json;

namespace Vigil.Orchestrator.Executor;

/// <summary>Evaluates a verification query. Returns null when the query has no data.</summary>
public interface IMetricQuery
{
    Task<double?> QueryAsync(string promql, CancellationToken ct);
}

/// <summary>Instant PromQL query against Prometheus (<c>/api/v1/query</c>); a vector result counts as its maximum.</summary>
public sealed class PrometheusQuery(HttpClient http) : IMetricQuery
{
    public const string HttpClientName = "prometheus";

    public async Task<double?> QueryAsync(string promql, CancellationToken ct)
    {
        var url = new Uri("/api/v1/query?query=" + Uri.EscapeDataString(promql), UriKind.Relative);
        using var doc = JsonDocument.Parse(await http.GetStringAsync(url, ct));
        var data = doc.RootElement.GetProperty("data");
        var result = data.GetProperty("result");
        return data.GetProperty("resultType").GetString() switch
        {
            "scalar" => Parse(result[1]),
            "vector" => result.EnumerateArray().Select(s => Parse(s.GetProperty("value")[1])).Where(v => v is not null).DefaultIfEmpty(null).Max(),
            _ => null,
        };
    }

    private static double? Parse(JsonElement value) =>
        double.TryParse(value.GetString(), NumberStyles.Float, CultureInfo.InvariantCulture, out var d) && double.IsFinite(d) ? d : null;
}
