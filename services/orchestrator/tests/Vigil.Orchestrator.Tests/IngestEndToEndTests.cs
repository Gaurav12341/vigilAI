using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Vigil.Contracts;
using Vigil.Orchestrator.Ingest;
using Vigil.Orchestrator.Messaging;
using Vigil.Orchestrator.Persistence;

namespace Vigil.Orchestrator.Tests;

/// <summary>Alertmanager webhook → outbox → Kafka → signal consumer → workflow → AwaitingApproval, on the real host.</summary>
[Collection(nameof(OrchestratorIntegration))]
public sealed class IngestEndToEndTests(OrchestratorFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("/health/live", "live")]
    [InlineData("/health/ready", "ready")]
    public async Task HealthEndpointsReportServiceAndStatus(string path, string expectedStatus)
    {
        using var client = fixture.Factory.CreateClient();
        using var response = await client.GetAsync(new Uri(path, UriKind.Relative), Ct);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(Ct));
        Assert.Equal(expectedStatus, body.RootElement.GetProperty("status").GetString());
        Assert.Equal("orchestrator", body.RootElement.GetProperty("service").GetString());
    }

    [Fact]
    public async Task FiringAlertBecomesAnIncidentThatReachesAwaitingApproval()
    {
        var labels = Labels();
        using var client = fixture.Factory.CreateClient();

        var ingest = await PostAsync(client, Payload(labels, DateTimeOffset.UtcNow.AddMinutes(-1)));
        Assert.Equal(1, ingest.Accepted);

        var fingerprint = AlertmanagerWebhook.Fingerprint(labels);
        var incident = await WaitForAsync(async () =>
        {
            var list = await fixture.Services.GetRequiredService<IncidentStore>().ListIncidentsAsync(200, Ct);
            var found = list.FirstOrDefault(i => i.Fingerprint == fingerprint);
            return found?.State == IncidentState.AwaitingApproval ? found : null;
        });

        Assert.Equal(Skill.Rca, incident.Skill);
        Assert.Equal("shopflow working set above 250MiB", incident.Annotations["summary"]);
        Assert.NotNull(incident.TraceParent);

        using var detail = JsonDocument.Parse(await client.GetStringAsync(new Uri($"/incidents/{incident.IncidentId}", UriKind.Relative), Ct));
        Assert.Equal("oom", detail.RootElement.GetProperty("diagnosis").GetProperty("category").GetString());
        Assert.Equal(incident.TraceParent!.Split('-')[1], detail.RootElement.GetProperty("traceId").GetString());
    }

    [Fact]
    public async Task RedeliveredAndRepeatedAlertsAreDeduplicated()
    {
        var labels = Labels();
        var startsAt = DateTimeOffset.UtcNow.AddMinutes(-2);
        using var client = fixture.Factory.CreateClient();

        Assert.Equal(1, (await PostAsync(client, Payload(labels, startsAt))).Accepted);
        var retry = await PostAsync(client, Payload(labels, startsAt));           // Alertmanager retry
        var repeat = await PostAsync(client, Payload(labels, startsAt.AddMinutes(1))); // re-fired within the window
        Assert.Equal((0, 1), (retry.Accepted, retry.Duplicates));
        Assert.Equal((0, 1), (repeat.Accepted, repeat.Duplicates));

        var fingerprint = AlertmanagerWebhook.Fingerprint(labels);
        await WaitForAsync(async () =>
        {
            var list = await fixture.Services.GetRequiredService<IncidentStore>().ListIncidentsAsync(200, Ct);
            return list.FirstOrDefault(i => i.Fingerprint == fingerprint && i.State == IncidentState.AwaitingApproval);
        });
        var matching = (await fixture.Services.GetRequiredService<IncidentStore>().ListIncidentsAsync(200, Ct)).Count(i => i.Fingerprint == fingerprint);
        Assert.Equal(1, matching);
    }

    [Fact]
    public async Task AlertFiringAgainAfterItsIncidentWasClosedOpensANewIncident()
    {
        var labels = Labels();
        var fingerprint = AlertmanagerWebhook.Fingerprint(labels);
        var store = fixture.Services.GetRequiredService<IncidentStore>();
        using var client = fixture.Factory.CreateClient();

        Assert.Equal(1, (await PostAsync(client, Payload(labels, DateTimeOffset.UtcNow.AddMinutes(-3)))).Accepted);
        var first = await WaitForAsync(async () =>
            (await store.ListIncidentsAsync(200, Ct)).FirstOrDefault(i => i.Fingerprint == fingerprint && i.State == IncidentState.AwaitingApproval));

        // Only a Proposed/AwaitingApproval incident can be handed off; an unknown one is 404.
        using (var missing = await client.PostAsJsonAsync(new Uri("/incidents/inc-nope/escalate", UriKind.Relative), new { reason = "x" }, Ct))
        {
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        }

        using (var escalate = await client.PostAsJsonAsync(new Uri($"/incidents/{first.IncidentId}/escalate", UriKind.Relative), new { reason = "test hand-off" }, Ct))
        {
            escalate.EnsureSuccessStatusCode();
        }

        using (var again = await client.PostAsJsonAsync(new Uri($"/incidents/{first.IncidentId}/escalate", UriKind.Relative), new { reason = "twice" }, Ct))
        {
            Assert.Equal(HttpStatusCode.OK, again.StatusCode); // idempotent: already Escalated
        }

        var closed = await store.GetIncidentAsync(first.IncidentId, Ct);
        Assert.Equal(IncidentState.Escalated, closed!.State);
        Assert.Equal("test hand-off", closed.EscalationReason);

        // Re-fires inside the dedupe window, after the close: a new occurrence, a new incident.
        Assert.Equal(1, (await PostAsync(client, Payload(labels, DateTimeOffset.UtcNow.AddMinutes(-1)))).Accepted);
        var second = await WaitForAsync(async () =>
            (await store.ListIncidentsAsync(200, Ct)).FirstOrDefault(i => i.Fingerprint == fingerprint && i.IncidentId != first.IncidentId));
        Assert.NotEqual(first.IncidentId, second.IncidentId);
    }

    [Fact]
    public async Task EscalatingAnInFlightIncidentIsRejected()
    {
        var store = fixture.Services.GetRequiredService<IncidentStore>();
        var u = Guid.NewGuid().ToString("N");
        var signal = new Signal
        {
            SignalId = "sig-" + u[..20],
            Source = SignalSource.Alertmanager,
            Kind = "ShopflowMemoryHigh",
            Labels = new Dictionary<string, string> { ["alertname"] = "ShopflowMemoryHigh", ["u"] = u },
            FirstSeen = DateTimeOffset.UtcNow,
            Fingerprint = u[..16],
        };
        var id = (await store.OpenIncidentAsync("t", "ce-" + u, signal, Skill.Rca, TimeSpan.FromMinutes(5), null, Ct)).IncidentId!;
        using var client = fixture.Factory.CreateClient();

        using var response = await client.PostAsJsonAsync(new Uri($"/incidents/{id}/escalate", UriKind.Relative), new { reason = "x" }, Ct);

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal(IncidentState.Detected, (await store.GetIncidentAsync(id, Ct))!.State);
    }

    [Fact]
    public async Task ResolvedAlertsAndPayloadsWithoutAlertnameAreIgnored()
    {
        using var client = fixture.Factory.CreateClient();
        var resolved = Payload(Labels(), DateTimeOffset.UtcNow, status: "resolved");
        Assert.Equal(1, (await PostAsync(client, resolved)).Ignored);

        using var bad = await client.PostAsync(new Uri("/webhooks/alertmanager", UriKind.Relative),
            new StringContent("{\"foo\":1}", Encoding.UTF8, "application/json"), Ct);
        Assert.Equal(HttpStatusCode.BadRequest, bad.StatusCode);
    }

    [Fact]
    public async Task InvalidSignalOnKafkaIsRejectedAtTheBoundary()
    {
        var consumer = fixture.Services.GetServices<Microsoft.Extensions.Hosting.IHostedService>().OfType<SignalConsumer>().Single();
        var ceId = "ce-" + Guid.NewGuid().ToString("N");
        var message = new Message<string, string>
        {
            Key = "k",
            Value = "{\"signalId\":\"s1\",\"source\":\"alertmanager\",\"kind\":\"X\",\"labels\":{},\"firstSeen\":\"2026-11-28T10:00:00Z\",\"fingerprint\":\"f\",\"extra\":1}",
            Headers = new Headers { { CeHeaders.Id, Encoding.UTF8.GetBytes(ceId) }, { CeHeaders.Type, Encoding.UTF8.GetBytes(Topics.SignalType) } },
        };

        await consumer.HandleAsync(message, Ct); // additionalProperties: false → rejected, no incident

        var list = await fixture.Services.GetRequiredService<IncidentStore>().ListIncidentsAsync(500, Ct);
        Assert.DoesNotContain(list, i => i.SignalId == "s1");
    }

    private static Dictionary<string, string> Labels() => new()
    {
        ["alertname"] = "ShopflowMemoryHigh",
        ["namespace"] = "shopflow",
        ["service"] = "shopflow",
        ["severity"] = "warning",
        ["test_id"] = Guid.NewGuid().ToString("N"),
    };

    private static object Payload(Dictionary<string, string> labels, DateTimeOffset startsAt, string status = "firing") => new
    {
        version = "4",
        status,
        receiver = "vigil-orchestrator",
        alerts = new[]
        {
            new { status, labels, annotations = new Dictionary<string, string> { ["summary"] = "shopflow working set above 250MiB" }, startsAt },
        },
    };

    private static async Task<IngestResult> PostAsync(HttpClient client, object payload)
    {
        using var response = await client.PostAsJsonAsync(new Uri("/webhooks/alertmanager", UriKind.Relative), payload, Ct);
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<IngestResult>(Ct))!;
    }

    private static async Task<T> WaitForAsync<T>(Func<Task<T?>> probe)
        where T : class
    {
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            if (await probe() is { } value)
            {
                return value;
            }

            await Task.Delay(200, Ct);
        }

        throw new TimeoutException("condition not met within 60s");
    }
}
