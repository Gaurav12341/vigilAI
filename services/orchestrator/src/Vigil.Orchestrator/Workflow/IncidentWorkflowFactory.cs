using Microsoft.Agents.AI.Workflows;

namespace Vigil.Orchestrator.Workflow;

/// <summary>
/// Builds the incident state machine as a Microsoft Agent Framework workflow:
/// triage → investigate → propose → [approval port] → execute.
/// The approval port is an Agent Framework <see cref="RequestPort"/>: the workflow halts there with
/// a pending external request that is part of the checkpoint, so an approval wait survives restarts.
/// Escalation can happen in any executor and ends the run.
/// A fresh graph is built per run (executors are cheap and hold no state; Postgres does).
/// </summary>
public sealed class IncidentWorkflowFactory(IServiceProvider services)
{
    public const string Name = "vigil-incident-rca";
    public const string ApprovalPortId = "approval";

    public Microsoft.Agents.AI.Workflows.Workflow Build()
    {
        var triage = ActivatorUtilities.CreateInstance<TriageExecutor>(services);
        var investigate = ActivatorUtilities.CreateInstance<InvestigateExecutor>(services);
        var propose = ActivatorUtilities.CreateInstance<ProposeExecutor>(services);
        var approval = RequestPort.Create<ApprovalRequested, ApprovalResolved>(ApprovalPortId);
        var execute = ActivatorUtilities.CreateInstance<ExecuteExecutor>(services);

        return new WorkflowBuilder(triage)
            .WithName(Name)
            .AddEdge(triage, investigate)
            .AddEdge(investigate, propose)
            .AddEdge(propose, approval)
            .AddEdge(approval, execute)
            .WithOutputFrom(triage, investigate, propose, execute)
            .Build();
    }
}
