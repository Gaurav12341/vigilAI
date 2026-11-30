import type { StreamEvent } from "@/lib/api-types";
import { kafkaRuntime } from "@/lib/server/kafka";

export const dynamic = "force-dynamic";

/**
 * Server-sent events bridged from Kafka. `?incident=<id>` narrows the stream to one incident.
 * A comment line every 15 s keeps proxies from closing an idle stream.
 */
export function GET(req: Request): Response {
  const only = new URL(req.url).searchParams.get("incident");
  const runtime = kafkaRuntime();
  runtime.start();
  const encoder = new TextEncoder();
  let cleanup = () => {};
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const send = (evt: StreamEvent) => {
        if (!only || evt.incidentId === only) {
          controller.enqueue(
            encoder.encode(`event: ${evt.topic}\ndata: ${JSON.stringify(evt)}\n\n`),
          );
        }
      };
      const heartbeat = setInterval(() => controller.enqueue(encoder.encode(": ping\n\n")), 15_000);
      runtime.events.on("event", send);
      controller.enqueue(encoder.encode(": connected\n\n"));
      cleanup = () => {
        clearInterval(heartbeat);
        runtime.events.off("event", send);
      };
      req.signal.addEventListener("abort", () => {
        cleanup();
        controller.close();
      });
    },
    cancel() {
      cleanup();
    },
  });
  return new Response(stream, {
    headers: {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
    },
  });
}
