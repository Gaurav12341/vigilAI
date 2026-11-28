using System.Text.Json;
using Vigil.Contracts;
using Vigil.Orchestrator.Contracts;
using Vigil.Orchestrator.Ingest;

namespace Vigil.Orchestrator.Tests;

public sealed class UnitTests
{
    private static readonly ContractValidator Contracts = ContractValidator.Load();

    [Fact]
    public void FingerprintIgnoresLabelOrderAndChangesWithLabels()
    {
        var a = new Dictionary<string, string> { ["alertname"] = "X", ["service"] = "shopflow" };
        var b = new Dictionary<string, string> { ["service"] = "shopflow", ["alertname"] = "X" };
        var c = new Dictionary<string, string> { ["service"] = "other", ["alertname"] = "X" };

        Assert.Equal(AlertmanagerWebhook.Fingerprint(a), AlertmanagerWebhook.Fingerprint(b));
        Assert.NotEqual(AlertmanagerWebhook.Fingerprint(a), AlertmanagerWebhook.Fingerprint(c));
        Assert.Matches("^[0-9a-f]{16}$", AlertmanagerWebhook.Fingerprint(a));
    }

    [Fact]
    public void SignalIdIsDeterministicPerOccurrence()
    {
        var t = DateTimeOffset.Parse("2026-11-28T10:00:00Z", System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(AlertmanagerWebhook.SignalId("f", t), AlertmanagerWebhook.SignalId("f", t));
        Assert.NotEqual(AlertmanagerWebhook.SignalId("f", t), AlertmanagerWebhook.SignalId("f", t.AddMinutes(1)));
    }

    [Fact]
    public void ValidatorRejectsUnknownPropertiesAndMissingFields()
    {
        Assert.Throws<ContractViolationException>(() => Contracts.Parse<Diagnosis>("""{"rootCause":"x","category":"oom","confidence":0.5,"evidence":[]}"""));
        Assert.Throws<ContractViolationException>(() => Contracts.Parse<Diagnosis>(
            """{"rootCause":"x","category":"oom","confidence":0.5,"evidence":[],"proposedAction":{"action":"restart_deployment","params":{}},"extra":true}"""));
        Assert.Throws<ContractViolationException>(() => Contracts.Parse<Diagnosis>(
            """{"rootCause":"x","category":"cosmic_rays","confidence":0.5,"evidence":[],"proposedAction":{"action":"restart_deployment","params":{}}}"""));
    }

    [Fact]
    public void ValidatorAcceptsTheFakeAgentDiagnosisAndSerializesValidRequests()
    {
        var d = Contracts.Parse<Diagnosis>(FakeAgent.Diagnosis);
        Assert.Equal(RcaCategory.Oom, d.Category);

        var json = Contracts.Serialize(new InvestigationRequest
        {
            IncidentId = "inc-1",
            StepId = "investigate",
            Alert = new AlertContext { Name = "A", FirstSeen = DateTimeOffset.UtcNow },
            Budget = new InvestigationBudget { MaxToolCalls = 5, MaxLlmTokens = 5000, DeadlineSeconds = 60 },
            Environment = InvestigationRequestEnvironment.Lite,
        });
        Assert.Equal("lite", JsonDocument.Parse(json).RootElement.GetProperty("environment").GetString());
    }

    [Fact]
    public void ValidatorRefusesToSerializeAnInvalidEvent()
    {
        var bad = new AgentStep { IncidentId = "i", StepId = "s", Agent = AgentStepAgent.RcaAgent, Kind = AgentStepKind.Thought, Summary = "x", TraceId = "not-hex" };
        Assert.Throws<ContractViolationException>(() => Contracts.Serialize(bad));
    }
}
