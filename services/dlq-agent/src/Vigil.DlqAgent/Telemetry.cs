using System.Diagnostics;

namespace Vigil.DlqAgent;

public static class DlqAgentTelemetry
{
    public const string Name = "Vigil.DlqAgent";
    public static readonly ActivitySource Source = new(Name);

    public static string CurrentTraceId() => Activity.Current?.TraceId.ToHexString() ?? new string('0', 32);
}
