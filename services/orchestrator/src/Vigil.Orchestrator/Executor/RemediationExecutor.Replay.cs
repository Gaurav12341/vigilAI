using System.Globalization;
using System.Text.Json;
using Confluent.Kafka;
using Vigil.Contracts;
using Vigil.Dlq;
using Vigil.Orchestrator.Dlq;
using Vigil.Orchestrator.Persistence;
using Vigil.Orchestrator.Remediation;

namespace Vigil.Orchestrator.Executor;

/// <summary>
/// replay_dlq, the DLQ half of the deterministic executor. No LLM: the fixes are data (declarative
/// transforms validated by dlq-agent), and every message is re-planned here with the same
/// <see cref="ReplayPlanner"/> against the consumer schema fetched from the registry.
/// <para>
/// Exactly-once replay, per DLQ coordinate, through the replay ledger:
/// dry run = read the claimed ranges and write the plan (one ledger row per message);
/// apply = per batch, mark rows <c>producing</c> together with the target topic's end offsets,
/// produce, mark <c>produced</c>. After a crash, <c>producing</c> rows are looked up in the target
/// topic (from the recorded end offsets, by the <c>x-vigil-replay-id</c> header): found → produced,
/// not found → sent again. A coordinate that is producing/produced/quarantined is never planned
/// again, by this proposal or any later one.
/// </para>
/// </summary>
public sealed partial class RemediationExecutor
{
    private sealed record ReplaySnapshot(string Topic, string Target, string Ranges, int MaxMessages);

    private async Task<IncidentState> ReplayAsync(RemediationProposal proposal, ActionRunRecord? run, CancellationToken ct)
    {
        var incidentId = proposal.IncidentId;
        var action = ActionCatalog.Validate(proposal.Action, proposal.Params, out var invalid);
        if (action is null)
        {
            return await FinishAsync(incidentId, proposal, ActionPhase.Failed, ActionResultStatus.RejectedNotAllowlisted, false, null, invalid!, rolledBack: false, ct);
        }

        var topic = action.Params["topic"];
        var ranges = ActionCatalog.ParseRanges(action.Params["ranges"])!;
        var max = int.Parse(action.Params["maxMessages"], CultureInfo.InvariantCulture);
        if (!options.Value.DlqTopics.TryGetValue(topic, out var target))
        {
            return await FinishAsync(incidentId, proposal, ActionPhase.Failed, ActionResultStatus.RejectedNotAllowlisted, false, null,
                $"{topic} is not an allow-listed dead-letter topic", rolledBack: false, ct);
        }

        if (max > options.Value.MaxReplayMessages)
        {
            return await FinishAsync(incidentId, proposal, ActionPhase.Failed, ActionResultStatus.RejectedNotAllowlisted, false, null,
                string.Create(CultureInfo.InvariantCulture, $"maxMessages {max} exceeds the executor's bound of {options.Value.MaxReplayMessages}"), rolledBack: false, ct);
        }

        run ??= await store.StartActionRunAsync(proposal.ProposalId, incidentId, ActionType.ReplayDlq,
            JsonSerializer.Serialize(new ReplaySnapshot(topic, target, action.Params["ranges"], max), Json), ct);

        if (run.Phase == ActionPhase.Started)
        {
            string? dryRunError;
            using (var span = Span("executor.dry_run", proposal))
            {
                dryRunError = await PlanReplayAsync(proposal, topic, target, ranges, max, ct);
                span?.SetTag("vigil.dry_run.error", dryRunError);
            }

            if (dryRunError is not null)
            {
                return await FinishAsync(incidentId, proposal, ActionPhase.Failed, ActionResultStatus.DryRunFailed, false, null, "dry run failed: " + dryRunError, false, ct);
            }

            run = run with { Phase = ActionPhase.DryRunOk };
        }

        if (run.Phase is ActionPhase.DryRunOk or ActionPhase.Applying)
        {
            using var span = Span("executor.apply", proposal);
            span?.SetTag("messaging.destination.name", target);
            try
            {
                if (run.Phase == ActionPhase.DryRunOk)
                {
                    await store.SetPhaseAsync(proposal.ProposalId, incidentId, ActionPhase.Applying, new { topic, target, ranges = action.Params["ranges"] }, ct);
                }

                var replayed = await ApplyReplayAsync(proposal, target, ct);
                span?.SetTag("vigil.replay.produced_now", replayed);
                await dlq.SettleNonReplaysAsync(proposal.ProposalId, ct);
            }
            catch (Exception ex) when (ex is KafkaException or TimeoutException)
            {
                // Nothing to roll back; rows still planned/producing are resumed by the next attempt.
                span?.SetStatus(System.Diagnostics.ActivityStatusCode.Error, ex.Message);
                throw;
            }

            await store.SetPhaseAsync(proposal.ProposalId, incidentId, ActionPhase.Applied, await SummaryDetailAsync(proposal.ProposalId, ct), ct, markApplied: true);
            run = (await store.GetActionRunAsync(proposal.ProposalId, ct))!;
        }

        await incidents.TransitionAsync(incidentId, Executing, IncidentState.Verifying, "replayed " + topic, ct);
        return await VerifyReplayAsync(proposal, run.AppliedAt!.Value, ct);
    }

    /// <summary>Reads the claimed ranges, plans every message and records the plan. Returns an error, or null.</summary>
    private async Task<string?> PlanReplayAsync(RemediationProposal proposal, string topic, string target, IReadOnlyList<OffsetRange> ranges, int max, CancellationToken ct)
    {
        var fixes = await dlq.FixesAsync(proposal.IncidentId, ct);
        if (fixes.Count == 0)
        {
            return "the incident has no fixes";
        }

        ConsumerSchema schema;
        try
        {
            schema = await schemas.GetAsync(options.Value.DlqSchemaGroup, target, ct);
        }
        catch (Exception ex) when (ex is HttpRequestException or JsonException or InvalidOperationException or Newtonsoft.Json.JsonException)
        {
            return $"consumer schema {options.Value.DlqSchemaGroup}/{target} unavailable: {ex.Message}";
        }

        IReadOnlyList<DlqMessage> messages;
        try
        {
            messages = await kafka.ReadAsync(topic, ranges, max, ct);
        }
        catch (Exception ex) when (ex is KafkaException or TimeoutException)
        {
            return $"could not read {topic}: {ex.Message}";
        }

        if (messages.Count == 0)
        {
            return $"no messages left in {topic} {string.Join(",", ranges)} (retention?)";
        }

        var rows = messages.Select(m =>
        {
            var plan = ReplayPlanner.Plan(m, fixes, schema);
            var replayId = DlqHeaders.ReplayIdFor(topic, m);
            return new LedgerRow(topic, m.Partition, m.Offset, replayId, plan.FixId, ReplayPlanner.Wire(plan.Disposition), LedgerStatus.Planned, m.Key,
                plan.Disposition == Disposition.Replay ? DlqKafka.ReplayHeaders(m, replayId, proposal.IncidentId) : new Dictionary<string, string>(),
                plan.Payload, plan.Error, null);
        }).ToList();
        await dlq.PlanAsync(proposal.IncidentId, proposal.ProposalId, target, rows, ct);

        var counts = rows.GroupBy(r => r.Disposition).ToDictionary(g => g.Key, g => g.Count(), StringComparer.Ordinal);
        var handledElsewhere = await dlq.HandledElsewhereAsync(topic, ranges, proposal.ProposalId, ct);
        await store.SetPhaseAsync(proposal.ProposalId, proposal.IncidentId, ActionPhase.DryRunOk, new { read = messages.Count, plan = counts, handledElsewhere }, ct);
        var planText = string.Join(", ", counts.Select(kv => $"{kv.Key}={kv.Value}"));
        LogReplayPlan(proposal.IncidentId, messages.Count, planText);
        return counts.GetValueOrDefault("replay") + counts.GetValueOrDefault("quarantine") > 0
            ? null
            : "no message would be replayed or quarantined: " + planText;
    }

    /// <summary>Resolves rows a crash left in 'producing', then produces the planned replays batch by batch.</summary>
    private async Task<int> ApplyReplayAsync(RemediationProposal proposal, string target, CancellationToken ct)
    {
        var inDoubt = await dlq.RowsAsync(proposal.ProposalId, LedgerStatus.Producing, int.MaxValue, ct);
        foreach (var group in inDoubt.GroupBy(r => r.TargetWatermarksJson ?? "{}", StringComparer.Ordinal))
        {
            var ids = group.Select(r => r.ReplayId).ToHashSet(StringComparer.Ordinal);
            var found = await kafka.FindReplaysAsync(target, DlqStore.ParseWatermarks(group.Key), ids, ct);
            await dlq.MarkProducedAsync(found, ct);
            var missing = ids.Except(found.Select(f => f.ReplayId), StringComparer.Ordinal).ToList();
            await dlq.MarkPlannedAgainAsync(missing, ct);
            LogInDoubt(proposal.IncidentId, ids.Count, found.Count);
        }

        var produced = 0;
        while (true)
        {
            var batch = await dlq.RowsAsync(proposal.ProposalId, LedgerStatus.Planned, options.Value.ReplayBatchSize, ct, disposition: "replay");
            if (batch.Count == 0)
            {
                return produced;
            }

            var watermarks = (await kafka.WatermarksAsync(target, ct)).ToDictionary(w => w.Partition, w => w.High);
            await dlq.MarkProducingAsync(proposal.ProposalId, [.. batch.Select(r => r.ReplayId)], watermarks, ct);
            var delivered = await kafka.ProduceAsync(target, [.. batch.Select(r => new ReplayMessage(r.ReplayId, r.Key, r.Headers, r.Payload!))], ct);
            await dlq.MarkProducedAsync(delivered, ct);
            produced += delivered.Count;
            if (options.Value.ReplayBatchPauseMs > 0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(options.Value.ReplayBatchPauseMs), clock, ct);
            }
        }
    }

    private async Task<IncidentState> VerifyReplayAsync(RemediationProposal proposal, DateTimeOffset appliedAt, CancellationToken ct)
    {
        var check = proposal.Verification;
        var window = options.Value.VerificationWindowOverrideSeconds > 0 ? options.Value.VerificationWindowOverrideSeconds : check.WindowSeconds;
        var grace = options.Value.VerificationWindowOverrideSeconds > 0 ? TimeSpan.Zero : SampleGrace;
        var wait = appliedAt + TimeSpan.FromSeconds(window) + grace - clock.GetUtcNow();
        if (wait > TimeSpan.Zero)
        {
            LogVerifyWait(proposal.IncidentId, (int)wait.TotalSeconds);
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

        var summary = await dlq.SummaryAsync(proposal.ProposalId, ct);
        var undelivered = summary.Where(kv => kv.Key.Disposition == "replay" && kv.Key.Status != LedgerStatus.Produced).Sum(kv => kv.Value);
        var counts = CountsText(summary);
        var metricOk = observed is { } v && ActionCatalog.Compare(v, check.Comparator, check.Threshold);
        if (metricOk && undelivered == 0)
        {
            return await FinishAsync(proposal.IncidentId, proposal, ActionPhase.Verified, ActionResultStatus.Succeeded, true, observed,
                $"{counts}. {check.Description}: observed {RemediationStore.Invariant(observed!.Value)} over {window}s", rolledBack: false, ct);
        }

        var why = undelivered > 0 ? string.Create(CultureInfo.InvariantCulture, $"{undelivered} planned replay(s) not delivered")
            : observed is { } o ? $"{RemediationStore.Invariant(o)} replayed message(s) were dead-lettered again within {window}s"
            : "the verification query returned no data" + (queryError is null ? string.Empty : $" ({queryError})");
        LogVerificationFailed(proposal.IncidentId, why, "replay_dlq is not reversible");
        return await FinishAsync(proposal.IncidentId, proposal, ActionPhase.Failed, ActionResultStatus.Failed, false, observed,
            $"verification failed: {why}. {counts}. A replay is not reversible; messages that failed again are back in the DLQ for a human.", rolledBack: false, ct);
    }

    private async Task<object> SummaryDetailAsync(string proposalId, CancellationToken ct) => new { ledger = CountsText(await dlq.SummaryAsync(proposalId, ct)) };

    internal static string CountsText(IReadOnlyDictionary<(string Disposition, string Status), int> summary)
    {
        int Count(Func<(string Disposition, string Status), bool> f) => summary.Where(kv => f(kv.Key)).Sum(kv => kv.Value);
        return string.Create(CultureInfo.InvariantCulture,
            $"replayed {Count(k => k.Status == LedgerStatus.Produced)}, quarantined {Count(k => k.Status == LedgerStatus.Quarantined)}, " +
            $"left for a human {Count(k => k.Disposition == "leave_for_human")}, unmatched {Count(k => k.Disposition == "unmatched")}, fix failed {Count(k => k.Disposition == "fix_failed")}");
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Incident {IncidentId}: replay plan over {Read} DLQ messages: {Plan}")]
    private partial void LogReplayPlan(string incidentId, int read, string plan);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Incident {IncidentId}: {InDoubt} replay(s) were in flight at a crash; {Found} found in the target topic, the rest are sent again")]
    private partial void LogInDoubt(string incidentId, int inDoubt, int found);
}
