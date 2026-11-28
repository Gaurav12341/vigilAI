using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using OpenTelemetry;
using OpenTelemetry.Context.Propagation;

namespace Shopflow.Messaging;

/// <summary>W3C trace-context propagation over Kafka headers (OTel messaging semconv).</summary>
public static class KafkaTracing
{
    public const string SourceName = "Shopflow.Messaging";
    public static readonly ActivitySource Source = new(SourceName);
    private static readonly TextMapPropagator Propagator = Propagators.DefaultTextMapPropagator;

    public static Activity? StartPublish(string topic, string key)
    {
        var activity = Source.StartActivity($"send {topic}", ActivityKind.Producer);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.operation.type", "send");
        activity?.SetTag("messaging.destination.name", topic);
        activity?.SetTag("messaging.kafka.message.key", key);
        return activity;
    }

    public static void Inject(Activity? activity, Headers headers)
    {
        if (activity is null)
        {
            return;
        }

        Propagator.Inject(new PropagationContext(activity.Context, Baggage.Current), headers,
            static (h, k, v) =>
            {
                h.Remove(k);
                h.Add(k, Encoding.UTF8.GetBytes(v));
            });
    }

    public static Activity? StartProcess(ConsumeResult<string, byte[]> result, string group)
    {
        var parent = Propagator.Extract(default, result.Message.Headers,
            static (h, k) => h.TryGetLastBytes(k, out var b) ? [Encoding.UTF8.GetString(b)] : []);
        var activity = Source.StartActivity($"process {result.Topic}", ActivityKind.Consumer, parent.ActivityContext);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.destination.name", result.Topic);
        activity?.SetTag("messaging.consumer.group.name", group);
        activity?.SetTag("messaging.destination.partition.id", result.Partition.Value.ToString(System.Globalization.CultureInfo.InvariantCulture));
        activity?.SetTag("messaging.kafka.offset", result.Offset.Value);
        activity?.SetTag("messaging.kafka.message.key", result.Message.Key);
        return activity;
    }
}
