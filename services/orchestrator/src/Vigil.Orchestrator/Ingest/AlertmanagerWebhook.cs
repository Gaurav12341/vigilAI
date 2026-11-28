using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Options;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Ingest;

/// <summary>Alertmanager webhook payload (version 4). Only the fields Vigil uses.</summary>
public sealed record AlertmanagerPayload(
    [property: JsonPropertyName("version")] string? Version,
    [property: JsonPropertyName("status")] string? Status,
    [property: JsonPropertyName("receiver")] string? Receiver,
    [property: JsonPropertyName("alerts")] IReadOnlyList<AlertmanagerAlert>? Alerts);

public sealed record AlertmanagerAlert(
    [property: JsonPropertyName("status")] string? Status,
    [property: JsonPropertyName("labels")] IReadOnlyDictionary<string, string>? Labels,
    [property: JsonPropertyName("annotations")] IReadOnlyDictionary<string, string>? Annotations,
    [property: JsonPropertyName("startsAt")] DateTimeOffset? StartsAt);

public sealed record IngestResult(int Accepted, int Duplicates, int Ignored);

/// <summary>
/// Ingest: <c>POST /webhooks/alertmanager</c>. Each firing alert becomes a fingerprinted
/// <c>Signal</c> written through the outbox to <c>vigil.signals.v1</c>. Resolved alerts are ignored
/// for now (verification in Phase 4 reads metrics directly).
/// </summary>
public static partial class AlertmanagerWebhook
{
    public static IEndpointRouteBuilder MapAlertmanagerWebhook(this IEndpointRouteBuilder app)
    {
        app.MapPost("/webhooks/alertmanager", HandleAsync);
        return app;
    }

    internal static async Task<IResult> HandleAsync(
        AlertmanagerPayload? payload, IncidentStore store, IOptions<OrchestratorOptions> options, ILoggerFactory loggers, CancellationToken ct)
    {
        if (payload?.Alerts is null)
        {
            return Results.BadRequest(new { error = "expected an Alertmanager webhook payload with alerts[]" });
        }

        var logger = loggers.CreateLogger("Vigil.Orchestrator.Ingest");
        int accepted = 0, duplicates = 0, ignored = 0;
        foreach (var alert in payload.Alerts)
        {
            if (!string.Equals(alert.Status, "firing", StringComparison.OrdinalIgnoreCase)
                || alert.Labels is null || !alert.Labels.TryGetValue("alertname", out var alertName) || string.IsNullOrWhiteSpace(alertName))
            {
                ignored++;
                continue;
            }

            var fingerprint = Fingerprint(alert.Labels);
            var startsAt = alert.StartsAt ?? DateTimeOffset.UtcNow;
            var signal = new SignalRecord(
                SignalId(fingerprint, startsAt), fingerprint, "alertmanager", alertName,
                alert.Labels, alert.Annotations ?? new Dictionary<string, string>(), startsAt);

            Activity.Current?.AddEvent(new ActivityEvent("vigil.signal", tags: new ActivityTagsCollection { ["vigil.signal.id"] = signal.SignalId, ["vigil.signal.kind"] = alertName }));
            if (await store.AcceptSignalAsync(signal, TimeSpan.FromSeconds(options.Value.SignalDedupeWindowSeconds), OrchestratorTelemetry.CurrentTraceParent(), ct))
            {
                accepted++;
                OrchestratorTelemetry.SignalsAccepted.Add(1);
                LogAccepted(logger, signal.SignalId, alertName, fingerprint);
            }
            else
            {
                duplicates++;
                OrchestratorTelemetry.SignalsDeduplicated.Add(1);
            }
        }

        return Results.Ok(new IngestResult(accepted, duplicates, ignored));
    }

    /// <summary>Stable 16-hex fingerprint over the alert's sorted label set (Alertmanager identity).</summary>
    public static string Fingerprint(IReadOnlyDictionary<string, string> labels)
    {
        var canonical = string.Join('\n', labels.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}={kv.Value}"));
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)))[..16];
    }

    /// <summary>Deterministic per occurrence: an Alertmanager retry of the same alert maps to the same id.</summary>
    public static string SignalId(string fingerprint, DateTimeOffset startsAt) =>
        "sig-" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(
            fingerprint + "|" + startsAt.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture))))[..20];

    [LoggerMessage(Level = LogLevel.Information, Message = "Accepted signal {SignalId} ({AlertName}, fingerprint {Fingerprint})")]
    private static partial void LogAccepted(ILogger logger, string signalId, string alertName, string fingerprint);
}
