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
/// </summary>
public sealed partial class IncidentRunner(
    IncidentWorkflowFactory workflows,
    PostgresCheckpointStore checkpoints,
    IncidentStore store,
    IOptions<OrchestratorOptions> options,
    ILogger<IncidentRunner> logger) : BackgroundService
{
    private const int MaxAttempts = 3;

    private static readonly JsonSerializerOptions CheckpointJson = new(JsonSerializerDefaults.Web);

    private readonly Channel<string> _queue = Channel.CreateUnbounded<string>();
    private readonly ConcurrentDictionary<string, Task> _running = new(StringComparer.Ordinal);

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
        await using var run = latest is null
            ? await InProcessExecution.RunStreamingAsync(workflow, new IncidentStarted(incidentId), manager, incidentId, ct)
            : await InProcessExecution.ResumeStreamingAsync(workflow, latest, manager, ct);

        string? error = null;
        await foreach (var evt in run.WatchStreamAsync(ct))
        {
            switch (evt)
            {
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

        // The framework reports a cancelled executor as a failure event; a shutdown is not a
        // failure (the next process resumes from the checkpoint), so surface it as cancellation.
        ct.ThrowIfCancellationRequested();

        if (error is not null)
        {
            activity?.SetStatus(ActivityStatusCode.Error, error);
        }

        return error;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Resuming in-flight incident {IncidentId} from its last checkpoint")]
    private partial void LogResuming(string incidentId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Incident {IncidentId} workflow stopped in {State} ({Reason})")]
    private partial void LogOutcome(string incidentId, string state, string? reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Incident {IncidentId} workflow attempt {Attempt} failed: {Error}")]
    private partial void LogRunFailed(string incidentId, int attempt, string error);
}
