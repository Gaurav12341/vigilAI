import pg from "pg";
import { config } from "./config";

// One pool per server process (survives Next dev hot reloads via globalThis).
const g = globalThis as unknown as { vigilPool?: pg.Pool; vigilSchema?: Promise<void> };

export function pool(): pg.Pool {
  g.vigilPool ??= new pg.Pool({ connectionString: config().databaseUrl, max: 5 });
  return g.vigilPool;
}

/**
 * The console's own table: a transactional outbox for the events it publishes
 * (vigil.decisions.v1). audit_log belongs to the orchestrator's migrations; the console only
 * appends rows to it, in the same transaction as the outbox row.
 */
export function ensureSchema(): Promise<void> {
  g.vigilSchema ??= pool()
    .query(
      `CREATE TABLE IF NOT EXISTS console_outbox (
         id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
         event_id     text NOT NULL UNIQUE,
         topic        text NOT NULL,
         message_key  text NOT NULL,
         ce_type      text NOT NULL,
         payload      text NOT NULL,
         created_at   timestamptz NOT NULL DEFAULT now(),
         published_at timestamptz
       );
       CREATE INDEX IF NOT EXISTS console_outbox_unpublished ON console_outbox (id) WHERE published_at IS NULL;`,
    )
    .then(() => undefined)
    .catch((err: unknown) => {
      g.vigilSchema = undefined;
      throw err;
    });
  return g.vigilSchema;
}
