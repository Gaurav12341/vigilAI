using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Extensions.Options;
using Vigil.Contracts;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Workflow;

/// <summary>
/// Runs incident workflows. On startup it reloads every in-flight incident and resumes it from
/// its latest Agent Framework checkpoint (Postgres); new incidents arrive through <see cref="Enqueue"/>.
/// A failed run is retried from the last checkpoint a few times, then the incident is marked Failed.
/// <para>
/// Approval wait: when the workflow reaches the approval port it emits a <see cref="RequestInfoEvent"/>.
/// If Postgres already holds a decision for the proposal, the runner answers it at once; otherwise
/// the run halts (the pending request is in the checkpoint) and frees its slot. The
/// <c>DecisionConsumer</c> stores a decision and re-enqueues the incident, which resumes from the
/// checkpoint, sees the request again and now finds the decision.
/// </para>
/// </summary>
public sealed partial class IncidentRunner(
    IncidentWorkflowFactory workflows,
    PostgresCheckpointStore checkpoints,
    IncidentStore store,
    RemediationStore remediation,
    IOptions<OrchestratorOptions> options,
    ILogger<IncidentRunner> logger) : BackgroundService
{
    private const int MaxAttempts = 3;

    private static readonly JsonSerializerOptions CheckpointJson = new(JsonSerializerDefaults.Web);

    private readonly Channel<string> _queue = Channel.CreateUnbounded<string>();
    private readonly ConcurrentDictionary<string, Task> _running = new(StringComparer.Ordinal);

    // Enqueued while already running (e.g. a decision arrived mid-run): run once more afterwards.
    private readonly ConcurrentDictionary<string, bool> _rerun = new(StringComparer.Ordinal);

    /// <summary>Incidents currently being driven by this process (tests, readiness).</summary>
    public IReadOnlyCollection<string> Running => [.. _running.Keys];

    public void Enqueue(string incidentId) => _queue.Writer.TryWrite(incidentId);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        foreach (var id in await store.ListInFlightAsync(stoppingToken))
        {
            LogResuming(id);
            Enqueue(id);
        }

        using var slots = new SemaphoreSlim(options.Value.MaxConcurrentIncidents);
        await foreach (var id in _queue.Reader.ReadAllAsync(stoppingToken))
        {
            if (_running.ContainsKey(id))
            {
                _rerun[id] = true;
                continue;
            }

            await slots.WaitAsync(stoppingToken);
            _running[id] = Task.Run(async () =>
            {
                try
                {
                    await RunWithRetriesAsync(id, stoppingToken);
                }
                finally
                {
                    _running.TryRemove(id, out _);
                    slots.Release();
                    if (_rerun.TryRemove(id, out _) && !stoppingToken.IsCancellationRequested)
                    {
                        Enqueue(id);
                    }
                }
            }, CancellationToken.None);
        }

        await Task.WhenAll(_running.Values);
    }

    private async Task RunWithRetriesAsync(string incidentId, CancellationToken ct)
    {
        for (var attempt = 1; attempt <= MaxAttempts && !ct.IsCancellationRequested; attempt++)
        {
            try
            {
                var error = await RunOnceAsync(incidentId, ct);
                if (error is null)
                {
                    return;
                }

                LogRunFailed(incidentId, attempt, error);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return; // shutting down: the next process resumes from the checkpoint
            }
#pragma warning disable CA1031 // a failed run must not kill the runner; it is retried, then marked Failed
            catch (Exception ex)
#pragma warning restore CA1031
            {
                LogRunFailed(incidentId, attempt, ex.Message);
            }

            await Task.Delay(TimeSpan.FromSeconds(2 * attempt), ct);
        }

        if (!ct.IsCancellationRequested)
        {
            await store.TransitionAsync(incidentId, IncidentStore.InFlight, IncidentState.Failed, $"workflow failed {MaxAttempts} times", CancellationToken.None);
        }
    }

    /// <summary>Runs (or resumes) the workflow until it stops. Returns an error message if it failed.</summary>
    internal async Task<string?> RunOnceAsync(string incidentId, CancellationToken ct)
    {
        var incident = await store.GetIncidentAsync(incidentId, ct);
        if (incident is null || !IncidentStore.InFlight.Contains(incident.State))
        {
            return null;
        }

        var latest = await checkpoints.LatestAsync(incidentId, ct);
        using var activity = OrchestratorTelemetry.Source.StartActivity(
            "incident.workflow", ActivityKind.Internal, OrchestratorTelemetry.ParentFrom(incident.TraceParent));
        activity?.SetTag("vigil.incident.id", incidentId);
        activity?.SetTag("vigil.workflow.resumed", latest is not null);
        activity?.SetTag("vigil.workflow.checkpoint_id", latest?.CheckpointId);

        var manager = CheckpointManager.CreateJson(checkpoints, CheckpointJson);
        var workflow = workflows.Build();
        StreamingRun run;
        try
        {
            run = latest is null
                ? await InProcessExecution.RunStreamingAsync(workflow, new IncidentStarted(incidentId), manager, incidentId, ct)
                : await InProcessExecution.ResumeStreamingAsync(workflow, latest, manager, ct);
        }
        catch (InvalidDataException ex) when (latest is not null)
        {
            // A checkpoint written by an older workflow graph (e.g. before Phase 4 added the approval
            // port) cannot be resumed (the framework throws InvalidDataException); retrying won't
            // change that. Hand it to a human with the reason.
            LogIncompatibleCheckpoint(incidentId, ex.Message);
            await store.TransitionAsync(incidentId, IncidentStore.InFlight, IncidentState.Escalated,
                "checkpoint from an older workflow version cannot be resumed", ct, escalationReason: "incompatible checkpoint: " + ex.Message);
            return null;
        }

        await using var _ = run;

        string? error = null;
        // blockOnPendingRequest: false → the stream ends when the workflow halts on the approval port.
        // A response sent while watching is only processed by the next watch, so watch again after
        // answering the port (verified against Agent Framework 1.28).
        var answered = true;
        while (answered)
        {
            answered = false;
            await foreach (var evt in run.WatchStreamAsync(blockOnPendingRequest: false, ct))
            {
                switch (evt)
                {
                    case RequestInfoEvent request when request.Request.TryGetDataAs<ApprovalRequested>(out var ask):
                        var decision = await remediation.GetDecisionAsync(ask.ProposalId, ct);
                        if (decision is null)
                        {
                            activity?.SetTag("vigil.workflow.awaiting_approval", ask.ProposalId);
                            LogAwaitingApproval(incidentId, ask.ProposalId);
                        }
                        else
                        {
                            await run.SendResponseAsync(request.Request.CreateResponse(new ApprovalResolved(
                                incidentId, ask.ProposalId, decision.Decision == ApprovalDecisionDecision.Approved, decision.By, decision.Reason)));
                            answered = true;
                        }

                        break;
                    case WorkflowOutputEvent output when output.Data is IncidentOutcome outcome:
                        LogOutcome(incidentId, outcome.State, outcome.Reason);
                        break;
                    case ExecutorFailedEvent failed:
                        error = $"executor {failed.ExecutorId} failed: {(failed.Data as Exception)?.Message ?? failed.Data?.ToString()}";
                        break;
                    case WorkflowErrorEvent wfError:
                        error = "workflow error: " + (wfError.Exception?.Message ?? "unknown");
                        break;
                }
            }
        }

        // The framework reports a cancelled executor as a failure event; a shutdown is not a
        // failure (the next process resumes from the checkpoint), so surface it as cancellation.
        ct.ThrowIfCancellationRequested();

        if (error is not null)
        {
            activity?.SetStatus(ActivityStatusCode.Error, error);
        }

        return error;
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Incident {IncidentId} has a checkpoint this workflow cannot resume ({Error}); escalating")]
    private partial void LogIncompatibleCheckpoint(string incidentId, string error);

    [LoggerMessage(Level = LogLevel.Information, Message = "Incident {IncidentId} is waiting for a decision on {ProposalId}")]
    private partial void LogAwaitingApproval(string incidentId, string proposalId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Resuming in-flight incident {IncidentId} from its last checkpoint")]
    private partial void LogResuming(string incidentId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Incident {IncidentId} workflow stopped in {State} ({Reason})")]
    private partial void LogOutcome(string incidentId, string state, string? reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Incident {IncidentId} workflow attempt {Attempt} failed: {Error}")]
    private partial void LogRunFailed(string incidentId, int attempt, string error);
}
