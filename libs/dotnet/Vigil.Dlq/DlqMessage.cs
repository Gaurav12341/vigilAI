namespace Vigil.Dlq;

/// <summary>
/// One dead-lettered message as both services see it: the dlq-agent reads it through
/// <c>kafka.peek_dlq</c> (headers and value as UTF-8 text), the executor straight from Kafka.
/// The same fields feed <see cref="ErrorSignature"/>, so both compute the same cluster key.
/// </summary>
public sealed record DlqMessage(int Partition, long Offset, string? Key, IReadOnlyDictionary<string, string> Headers, string? Value)
{
    public string? Header(string name) => Headers.TryGetValue(name, out var v) ? v : null;

    /// <summary>"partition:offset", the message's coordinate in the DLQ topic.</summary>
    public string Coordinate => FormattableString.Invariant($"{Partition}:{Offset}");
}

/// <summary>Header names: shopflow's dead-letter headers and the ones Vigil adds on replay.</summary>
public static class DlqHeaders
{
    public const string ErrorType = "x-error-type";
    public const string ErrorMessage = "x-error-message";
    public const string OriginalTopic = "x-original-topic";
    public const string FailedAt = "x-failed-at";

    /// <summary>Set on every replayed message: unique per DLQ coordinate (<c>dlqTopic/partition:offset</c>).</summary>
    public const string ReplayId = "x-vigil-replay-id";

    /// <summary>Incident whose approved proposal replayed the message.</summary>
    public const string ReplayIncident = "x-vigil-replay-incident";

    /// <summary>Shopflow's own error headers, stripped from a replayed copy so it looks like a fresh message.</summary>
    public static bool IsDeadLetterHeader(string name) =>
        name.StartsWith("x-", StringComparison.Ordinal) && !name.StartsWith("x-vigil-", StringComparison.Ordinal);

    public static string ReplayIdFor(string dlqTopic, DlqMessage message) => $"{dlqTopic}/{message.Coordinate}";
}
