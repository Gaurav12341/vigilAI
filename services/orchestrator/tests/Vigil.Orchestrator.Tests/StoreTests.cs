using Microsoft.Extensions.DependencyInjection;
using Vigil.Contracts;
using Vigil.Orchestrator.Persistence;

namespace Vigil.Orchestrator.Tests;

/// <summary>Idempotency of every IncidentStore write (the basis of "resume, never double-execute").</summary>
[Collection(nameof(OrchestratorIntegration))]
public sealed class StoreTests(OrchestratorFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IncidentStore Store => fixture.Services.GetRequiredService<IncidentStore>();

    [Fact]
    public async Task MigrationsAreIdempotent()
    {
        var migrator = fixture.Services.GetRequiredService<Migrator>();
        await migrator.MigrateAsync(Ct);
        await migrator.MigrateAsync(Ct);
        Assert.NotEmpty(Migrator.Scripts());
    }

    [Fact]
    public async Task SameCloudEventTwiceOpensOneIncident()
    {
        var signal = NewSignal();
        var first = await Store.OpenIncidentAsync("t", "ce-" + signal.SignalId, signal, Skill.Rca, TimeSpan.FromMinutes(5), null, Ct);
        var again = await Store.OpenIncidentAsync("t", "ce-" + signal.SignalId, signal, Skill.Rca, TimeSpan.FromMinutes(5), null, Ct);

        Assert.Equal(OpenIncidentOutcome.Opened, first.Outcome);
        Assert.Equal(OpenIncidentOutcome.DuplicateEvent, again.Outcome);
    }

    [Fact]
    public async Task NewSignalWithSameFingerprintAttachesToTheOpenIncident()
    {
        var signal = NewSignal();
        var first = await Store.OpenIncidentAsync("t", "ce-a" + signal.SignalId, signal, Skill.Rca, TimeSpan.FromMinutes(5), null, Ct);
        signal.SignalId += "-2";
        var second = await Store.OpenIncidentAsync("t", "ce-b" + signal.SignalId, signal, Skill.Rca, TimeSpan.FromMinutes(5), null, Ct);

        Assert.Equal(OpenIncidentOutcome.AttachedToOpen, second.Outcome);
        Assert.Equal(first.IncidentId, second.IncidentId);
        Assert.Equal(2, (await Store.GetIncidentAsync(first.IncidentId!, Ct))!.SignalCount);
    }

    [Fact]
    public async Task TransitionsAreIdempotentAndGuarded()
    {
        var signal = NewSignal();
        var id = (await Store.OpenIncidentAsync("t", "ce-" + signal.SignalId, signal, Skill.Rca, TimeSpan.FromMinutes(5), null, Ct)).IncidentId!;
        var fromDetected = new HashSet<IncidentState> { IncidentState.Detected };

        Assert.Equal(TransitionOutcome.Applied, await Store.TransitionAsync(id, fromDetected, IncidentState.Triaging, null, Ct));
        Assert.Equal(TransitionOutcome.AlreadyInState, await Store.TransitionAsync(id, fromDetected, IncidentState.Triaging, null, Ct));
        Assert.Equal(TransitionOutcome.NotAllowed, await Store.TransitionAsync(id, fromDetected, IncidentState.Proposed, null, Ct));
        Assert.Equal(2, (await Store.ListTransitionsAsync(id, Ct)).Count);
    }

    [Fact]
    public async Task StepsAreRecordedOnce()
    {
        var signal = NewSignal();
        var id = (await Store.OpenIncidentAsync("t", "ce-" + signal.SignalId, signal, Skill.Rca, TimeSpan.FromMinutes(5), null, Ct)).IncidentId!;
        var step = new AgentStep { IncidentId = id, StepId = "s-1", Agent = AgentStepAgent.RcaAgent, Kind = AgentStepKind.Thought, Summary = "x", TraceId = new string('a', 32) };

        Assert.True(await Store.RecordStepAsync(step, Ct));
        Assert.False(await Store.RecordStepAsync(step, Ct));
        Assert.Single(await Store.ListStepsAsync(id, Ct));
        Assert.Equal(1, (await Store.GetIncidentAsync(id, Ct))!.StepsUsed);
    }

    private static Signal NewSignal()
    {
        var u = Guid.NewGuid().ToString("N");
        return new Signal
        {
            SignalId = "sig-" + u[..20],
            Source = SignalSource.Alertmanager,
            Kind = "ShopflowHighLatency",
            Labels = new Dictionary<string, string> { ["alertname"] = "ShopflowHighLatency", ["u"] = u },
            FirstSeen = DateTimeOffset.UtcNow,
            Fingerprint = u[..16],
        };
    }
}
