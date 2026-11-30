/** BFF configuration from env vars (CLAUDE.md §14). Read lazily so `next build` needs none of them. */
export function config() {
  return {
    orchestratorUrl: process.env.ORCHESTRATOR_URL ?? "http://localhost:8080",
    kafkaBootstrap: process.env.KAFKA_BOOTSTRAP ?? "localhost:9092",
    databaseUrl: process.env.DATABASE_URL ?? "postgres://vigil:vigil@localhost:5432/vigil",
    outboxPollMs: Number(process.env.OUTBOX_POLL_MS ?? "250"),
  };
}
