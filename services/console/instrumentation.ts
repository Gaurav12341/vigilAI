// Next.js calls register() once per server process: start the outbox publisher and the
// Kafka → SSE consumer there (Node runtime only; the Kafka client is a native module).
export async function register(): Promise<void> {
  if (process.env.NEXT_RUNTIME === "nodejs" && process.env.CONSOLE_KAFKA !== "off") {
    const { kafkaRuntime } = await import("./lib/server/kafka");
    kafkaRuntime().start();
  }
}
