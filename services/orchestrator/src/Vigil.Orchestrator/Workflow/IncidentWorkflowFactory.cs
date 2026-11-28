using Microsoft.Agents.AI.Workflows;

namespace Vigil.Orchestrator.Workflow;

/// <summary>
/// Builds the incident state machine as a Microsoft Agent Framework workflow:
/// triage → investigate → propose. Escalation can happen in any executor and ends the run.
/// A fresh graph is built per run (executors are cheap and hold no state; Postgres does).
/// </summary>
public sealed class IncidentWorkflowFactory(IServiceProvider services)
{
    public const string Name = "vigil-incident-rca";

    public Microsoft.Agents.AI.Workflows.Workflow Build()
    {
        var triage = ActivatorUtilities.CreateInstance<TriageExecutor>(services);
        var investigate = ActivatorUtilities.CreateInstance<InvestigateExecutor>(services);
        var propose = ActivatorUtilities.CreateInstance<ProposeExecutor>(services);

        return new WorkflowBuilder(triage)
            .WithName(Name)
            .AddEdge(triage, investigate)
            .AddEdge(investigate, propose)
            .WithOutputFrom(triage, investigate, propose)
            .Build();
    }
}
