using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Vigil.Contracts;
using Vigil.Orchestrator.Dlq;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Remediation;
using Vigil.Orchestrator.Telemetry;

namespace Vigil.Orchestrator.Executor;

/// <summary>
/// The deterministic executor (CLAUDE.md §2.2, §7): the only code that writes to the platform.
/// No LLM is involved. Given an approved proposal it re-validates the action against the
/// allow-list, snapshots the target, dry-runs, applies, waits for the verification window,
/// evaluates the proposal's metric check and rolls back when it fails.
/// Every phase is persisted before the next one starts, so a crash resumes where it stopped and
/// never applies twice (a half-finished apply is detected with <see cref="IClusterAdapter.IsAppliedAsync"/>).
/// </summary>
public sealed partial class RemediationExecutor(
    IClusterAdapter adapter,
    IMetricQuery metrics,
    RemediationStore store,
    IncidentStore incidents,
    DlqStore dlq,
    IDlqKafka kafka,
    IConsumerSchemaSource schemas,
    IOptions<OrchestratorOptions> options,
    TimeProvider clock,
    ILogger<RemediationExecutor> logger)
{
    /// <summary>Wait this long past the window so the last pre-change samples have aged out of it.</summary>
    public static readonly TimeSpan SampleGrace = TimeSpan.FromSeconds(15);

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private static readonly IReadOnlySet<IncidentState> Executing = new HashSet<IncidentState> { IncidentState.Executing };
    private static readonly IReadOnlySet<IncidentState> ExecutingOrVerifying = new HashSet<IncidentState> { IncidentState.Executing, IncidentState.Verifying };

    /// <summary>Runs (or resumes) the approved proposal. The incident must be in Executing or Verifying.</summary>
    public async Task<IncidentState> ExecuteAsync(RemediationProposal proposal, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(proposal);
        var incidentId = proposal.IncidentId;
        var run = await store.GetActionRunAsync(proposal.ProposalId, ct);
        if (run?.ResultJson is not null)
        {
            return await FinalStateAsync(incidentId, JsonSerializer.Deserialize<ActionResult>(run.ResultJson, Json)!, ct);
        }

        if (proposal.Action == ActionType.ReplayDlq)
        {
            return await ReplayAsync(proposal, run, ct);
        }

        // Defense in depth: the proposal was validated when it was built; validate again here.
        var action = ActionCatalog.Validate(proposal.Action, proposal.Params, out var invalid);
        if (action is null)
        {
            return await FinishAsync(incidentId, proposal, ActionPhase.Failed, ActionResultStatus.RejectedNotAllowlisted, false, null, invalid!, rolledBack: false, ct);
        }

        if (!adapter.Supports(action.Action))
        {
            return await FinishAsync(incidentId, proposal, ActionPhase.Failed, ActionResultStatus.DryRunFailed, false, null,
                $"{ActionCatalog.Wire(action.Action)} is not supported by the {adapter.Name} adapter", rolledBack: false, ct);
        }

        TargetState before;
        if (run is null)
        {
            try
            {
                using (Span("executor.inspect", proposal))
                {
                    before = await adapter.InspectAsync(action, ct);
                }
            }
            catch (Exception ex) when (ex is HttpRequestException or InvalidOperationException or JsonException)
            {
                return await FinishAsync(incidentId, proposal, ActionPhase.Failed, ActionResultStatus.DryRunFailed, false, null, "could not read the target: " + ex.Message, false, ct);
            }

            run = await store.StartActionRunAsync(proposal.ProposalId, incidentId, action.Action, JsonSerializer.Serialize(before, Json), ct);
        }

        before = JsonSerializer.Deserialize<TargetState>(run.SnapshotJson!, Json)!;

        if (run.Phase == ActionPhase.Started)
        {
            string? dryRunError;
            using (Span("executor.dry_run", proposal))
            {
                dryRunError = await adapter.DryRunAsync(action, before, ct);
            }

            if (dryRunError is not null)
            {
                return await FinishAsync(incidentId, proposal, ActionPhase.Failed, ActionResultStatus.DryRunFailed, false, null, "dry run failed: " + dryRunError, false, ct);
            }

            await store.SetPhaseAsync(proposal.ProposalId, incidentId, ActionPhase.DryRunOk, new { adapter = adapter.Name }, ct);
            run = run with { Phase = ActionPhase.DryRunOk };
        }

        if (run.Phase is ActionPhase.DryRunOk or ActionPhase.Applying)
        {
            using var span = Span("executor.apply", proposal);
            try
            {
                if (run.Phase == ActionPhase.Applying && await adapter.IsAppliedAsync(action, before, ct))
                {
                    span?.SetTag("vigil.executor.already_applied", true);
                    LogAlreadyApplied(incidentId, proposal.ProposalId);
                }
                else
                {
                    await store.SetPhaseAsync(proposal.ProposalId, incidentId, ActionPhase.Applying, new { action.Params }, ct);
                    await adapter.ApplyAsync(action, before, ct);
                }
            }
            catch (HttpRequestException ex)
            {
                span?.SetStatus(ActivityStatusCode.Error, ex.Message);
                var rollbackError = action.Spec.Reversible ? await adapter.RollbackAsync(action, before, ct) : "not reversible";
                return await FinishAsync(incidentId, proposal, rollbackError is null ? ActionPhase.RolledBack : ActionPhase.Failed, ActionResultStatus.Failed, false, null,
                    "apply failed: " + ex.Message, rolledBack: rollbackError is null, ct);
            }

            await store.SetPhaseAsync(proposal.ProposalId, incidentId, ActionPhase.Applied, null, ct, markApplied: true);
            run = (await store.GetActionRunAsync(proposal.ProposalId, ct))!;
        }

        await incidents.TransitionAsync(incidentId, Executing, IncidentState.Verifying, "applied " + ActionCatalog.Wire(action.Action), ct);
        return await VerifyAsync(incidentId, proposal, action, before, run.AppliedAt!.Value, ct);
    }

    private async Task<IncidentState> VerifyAsync(string incidentId, RemediationProposal proposal, ValidatedAction action, TargetState before, DateTimeOffset appliedAt, CancellationToken ct)
    {
        var check = proposal.Verification;
        var window = options.Value.VerificationWindowOverrideSeconds > 0 ? options.Value.VerificationWindowOverrideSeconds : check.WindowSeconds;
        var grace = options.Value.VerificationWindowOverrideSeconds > 0 ? TimeSpan.Zero : SampleGrace;
        var due = appliedAt + TimeSpan.FromSeconds(window) + grace;
        var wait = due - clock.GetUtcNow();
        if (wait > TimeSpan.Zero)
        {
            LogVerifyWait(incidentId, (int)wait.TotalSeconds);
            await Task.Delay(wait, clock, ct);
        }

        var promql = check.Promql.Replace("{window}", window.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal);
        double? observed;
        string? queryError = null;
        using (var span = Span("executor.verify", proposal))
        {
            span?.SetTag("vigil.verification.promql", promql);
            try
            {
                observed = await metrics.QueryAsync(promql, ct);
            }
            catch (Exception ex) when (ex is HttpRequestException or JsonException or KeyNotFoundException or InvalidOperationException)
            {
                observed = null;
                queryError = ex.Message;
            }

            span?.SetTag("vigil.verification.observed", observed);
        }

        var cmp = IncidentStore.Wire(check.Comparator);
        var threshold = RemediationStore.Invariant(check.Threshold);
        if (observed is { } value && ActionCatalog.Compare(value, check.Comparator, check.Threshold))
        {
            return await FinishAsync(incidentId, proposal, ActionPhase.Verified, ActionResultStatus.Succeeded, true, value,
                $"{check.Description}: observed {RemediationStore.Invariant(value)} {cmp} {threshold} over {window}s", rolledBack: false, ct);
        }

        var why = observed is { } v
            ? $"observed {RemediationStore.Invariant(v)}, expected {cmp} {threshold} over {window}s"
            : "the verification query returned no data" + (queryError is null ? string.Empty : $" ({queryError})");
        string? rollbackError;
        using (var span = Span("executor.rollback", proposal))
        {
            rollbackError = action.Spec.Reversible ? await adapter.RollbackAsync(action, before, ct) : $"{ActionCatalog.Wire(action.Action)} is not reversible";
            span?.SetTag("vigil.rollback.error", rollbackError);
        }

        LogVerificationFailed(incidentId, why, rollbackError ?? "rolled back");
        return await FinishAsync(incidentId, proposal, rollbackError is null ? ActionPhase.RolledBack : ActionPhase.Failed, ActionResultStatus.Failed, false, observed,
            $"verification failed: {why}. " + (rollbackError is null ? "Rolled back to the previous state." : "Rollback: " + rollbackError + "."),
            rolledBack: rollbackError is null, ct);
    }

    private async Task<IncidentState> FinishAsync(string incidentId, RemediationProposal proposal, string phase, ActionResultStatus status, bool passed, double? observed,
        string detail, bool rolledBack, CancellationToken ct)
    {
        var result = new ActionResult
        {
            ProposalId = proposal.ProposalId,
            Status = status,
            Verification = new VerificationResult { Passed = passed, Observed = observed, Detail = detail.Length > 2000 ? detail[..2000] : detail },
            RolledBack = rolledBack,
        };
        await store.FinishActionRunAsync(incidentId, proposal.Action, phase, result, ct);
        return await FinalStateAsync(incidentId, result, ct);
    }

    private async Task<IncidentState> FinalStateAsync(string incidentId, ActionResult result, CancellationToken ct)
    {
        var to = result.Status == ActionResultStatus.Succeeded ? IncidentState.Resolved : IncidentState.Failed;
        await incidents.TransitionAsync(incidentId, ExecutingOrVerifying, to, result.Verification.Detail, ct);
        return to;
    }

    private static Activity? Span(string name, RemediationProposal proposal)
    {
        var activity = OrchestratorTelemetry.Source.StartActivity(name);
        activity?.SetTag("vigil.incident.id", proposal.IncidentId);
        activity?.SetTag("vigil.proposal.id", proposal.ProposalId);
        activity?.SetTag("vigil.action", ActionCatalog.Wire(proposal.Action));
        return activity;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Incident {IncidentId}: proposal {ProposalId} was already applied before the restart; not applying again")]
    private partial void LogAlreadyApplied(string incidentId, string proposalId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Incident {IncidentId}: verifying in {Seconds}s")]
    private partial void LogVerifyWait(string incidentId, int seconds);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Incident {IncidentId}: verification failed ({Why}); rollback: {Rollback}")]
    private partial void LogVerificationFailed(string incidentId, string why, string rollback);
}
