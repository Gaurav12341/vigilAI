"use client";

import { useEffect, useRef, useState } from "react";
import { StreamEventSchema, type StreamEvent } from "@/lib/api-types";

/**
 * Subscribes to the console's SSE stream (Kafka-bridged). EventSource reconnects by itself; the
 * hook reports whether the stream is currently connected so the UI can say "live" honestly.
 */
export function useEventStream(onEvent: (evt: StreamEvent) => void, incidentId?: string): boolean {
  const handler = useRef(onEvent);
  const [connected, setConnected] = useState(false);
  useEffect(() => {
    handler.current = onEvent;
  }, [onEvent]);

  useEffect(() => {
    const url = incidentId
      ? `/api/stream?incident=${encodeURIComponent(incidentId)}`
      : "/api/stream";
    const source = new EventSource(url);
    const listener = (e: MessageEvent<string>) => {
      const parsed = StreamEventSchema.safeParse(JSON.parse(e.data));
      if (parsed.success) handler.current(parsed.data);
    };
    const topics = ["incidents", "agent-steps", "proposals", "decisions", "actions"] as const;
    topics.forEach((t) => source.addEventListener(t, listener));
    source.onopen = () => setConnected(true);
    source.onerror = () => setConnected(false);
    return () => {
      topics.forEach((t) => source.removeEventListener(t, listener));
      source.close();
    };
  }, [incidentId]);

  return connected;
}

export function LiveIndicator({ connected }: { connected: boolean }) {
  return (
    <span
      className="inline-flex items-center gap-1.5 text-xs text-muted"
      data-testid="live-indicator"
      data-connected={connected}
    >
      <span
        className={
          connected
            ? "live-dot size-1.5 rounded-full bg-emerald-400"
            : "size-1.5 rounded-full bg-zinc-600"
        }
        aria-hidden
      />
      {connected ? "Live" : "Reconnecting"}
    </span>
  );
}
