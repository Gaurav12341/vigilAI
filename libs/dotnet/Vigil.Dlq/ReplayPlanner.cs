using System.Text.Json;
using System.Text.Json.Nodes;
using Vigil.Contracts;

namespace Vigil.Dlq;

/// <summary>What happens to one dead-lettered message under a set of fixes.</summary>
public enum Disposition
{
    /// <summary>Fixed (or unchanged for a retry) and valid against the consumer schema: replay it.</summary>
    Replay,

    /// <summary>The cluster's fix is quarantine: never replayed, reported.</summary>
    Quarantine,

    /// <summary>schema_evolution / escalate: needs a human (a code or schema change); left in the DLQ.</summary>
    LeaveForHuman,

    /// <summary>No fix matches the message's signature (it was not in the agent's sample): left in the DLQ.</summary>
    Unmatched,

    /// <summary>The fix did not produce a schema-valid message for this one: left in the DLQ.</summary>
    FixFailed,
}

/// <summary>A message's disposition; <see cref="Payload"/> is the exact bytes (UTF-8 JSON) to replay.</summary>
public sealed record PlannedMessage(DlqMessage Message, string Signature, string? FixId, Disposition Disposition, string? Payload, string? Error);

/// <summary>
/// Decides, per message, what a set of <see cref="DlqFix"/>es does with it. Pure and deterministic:
/// the dlq-agent uses it to validate a fix on its sample, the orchestrator's executor to plan and
/// re-check every replay. Nothing is replayed unless it passes the consumer schema.
/// </summary>
public static class ReplayPlanner
{
    private static readonly JsonSerializerOptions Compact = new() { WriteIndented = false };

    public static PlannedMessage Plan(DlqMessage message, IReadOnlyList<DlqFix> fixes, ConsumerSchema schema)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(fixes);
        ArgumentNullException.ThrowIfNull(schema);
        var signature = ErrorSignature.Compute(message);
        var fix = fixes.FirstOrDefault(f => string.Equals(f.ErrorSignature, signature, StringComparison.Ordinal));
        if (fix is null)
        {
            return new PlannedMessage(message, signature, null, Disposition.Unmatched, null, "no fix matches this error signature");
        }

        return fix.FixType switch
        {
            DlqFixFixType.JsonTransform => Transform(message, signature, fix, schema),
            DlqFixFixType.RetryWithBackoff => Checked(message, signature, fix, message.Value, schema),
            DlqFixFixType.Quarantine => new PlannedMessage(message, signature, fix.FixId, Disposition.Quarantine, null, null),
            _ => new PlannedMessage(message, signature, fix.FixId, Disposition.LeaveForHuman, null, null),
        };
    }

    private static PlannedMessage Transform(DlqMessage message, string signature, DlqFix fix, ConsumerSchema schema)
    {
        if (message.Value is null)
        {
            return Failed(message, signature, fix, "empty payload");
        }

        try
        {
            var node = JsonNode.Parse(message.Value) ?? throw new TransformException("payload is JSON null");
            var fixedNode = JsonTransform.Apply(fix.Transform, node);
            return Checked(message, signature, fix, fixedNode.ToJsonString(Compact), schema);
        }
        catch (JsonException)
        {
            return Failed(message, signature, fix, "payload is not valid JSON");
        }
        catch (TransformException ex)
        {
            return Failed(message, signature, fix, ex.Message);
        }
    }

    private static PlannedMessage Checked(DlqMessage message, string signature, DlqFix fix, string? payload, ConsumerSchema schema)
    {
        if (payload is null)
        {
            return Failed(message, signature, fix, "empty payload");
        }

        var errors = schema.Validate(payload);
        return errors.Count == 0
            ? new PlannedMessage(message, signature, fix.FixId, Disposition.Replay, payload, null)
            : Failed(message, signature, fix, "consumer schema: " + string.Join("; ", errors.Take(3)));
    }

    private static PlannedMessage Failed(DlqMessage message, string signature, DlqFix fix, string error) =>
        new(message, signature, fix.FixId, Disposition.FixFailed, null, error);

    public static string Wire(Disposition d) => d switch
    {
        Disposition.Replay => "replay",
        Disposition.Quarantine => "quarantine",
        Disposition.LeaveForHuman => "leave_for_human",
        Disposition.Unmatched => "unmatched",
        Disposition.FixFailed => "fix_failed",
        _ => d.ToString(),
    };
}
