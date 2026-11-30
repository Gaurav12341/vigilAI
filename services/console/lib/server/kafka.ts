import { EventEmitter } from "node:events";
import { hostname } from "node:os";
import kafkaJs from "@confluentinc/kafka-javascript";
import type pg from "pg";
import type { StreamEvent } from "../api-types";
import { config } from "./config";
import { ensureSchema, pool } from "./db";

const { KafkaJS } = kafkaJs;
type Producer = ReturnType<InstanceType<typeof KafkaJS.Kafka>["producer"]>;

const g = globalThis as unknown as { vigilKafka?: KafkaRuntime };

/** Kafka topic → stream topic name the UI understands. */
export const STREAM_TOPICS: Record<string, StreamEvent["topic"]> = {
  "vigil.incidents.v1": "incidents",
  "vigil.agent-steps.v1": "agent-steps",
  "vigil.proposals.v1": "proposals",
  "vigil.decisions.v1": "decisions",
  "vigil.actions.v1": "actions",
};

/** Turns one Kafka record into a stream event (null if it is not for the UI or unreadable). */
export function toStreamEvent(
  topic: string,
  key: string | undefined,
  value: string | undefined,
): StreamEvent | null {
  const mapped = STREAM_TOPICS[topic];
  if (!mapped || !key || !value) {
    return null;
  }
  try {
    return { topic: mapped, incidentId: key, payload: JSON.parse(value) as unknown };
  } catch {
    return null;
  }
}

/**
 * Publishes unpublished console_outbox rows (CloudEvents binary mode, like the orchestrator's
 * outbox). Rows are claimed with SKIP LOCKED so several console replicas never send one twice;
 * a crash between send and mark re-sends it, and consumers dedupe on ce_id.
 */
export async function publishOutboxBatch(
  db: pg.Pool,
  send: (row: OutboxRow) => Promise<void>,
): Promise<number> {
  const client = await db.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query<OutboxRow>(
      `SELECT id, event_id, topic, message_key, ce_type, payload FROM console_outbox
       WHERE published_at IS NULL ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED`,
    );
    for (const row of rows) {
      await send(row);
      await client.query("UPDATE console_outbox SET published_at = now() WHERE id = $1", [row.id]);
    }
    await client.query("COMMIT");
    return rows.length;
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
}

export interface OutboxRow {
  id: string;
  event_id: string;
  topic: string;
  message_key: string;
  ce_type: string;
  payload: string;
}

class KafkaRuntime {
  readonly events = new EventEmitter();
  private producer?: Promise<Producer>;
  private started = false;

  constructor() {
    this.events.setMaxListeners(1000);
  }

  private kafka() {
    return new KafkaJS.Kafka({
      kafkaJS: { brokers: config().kafkaBootstrap.split(","), logLevel: KafkaJS.logLevel.NOTHING },
    });
  }

  private getProducer(): Promise<Producer> {
    this.producer ??= (async () => {
      const p = this.kafka().producer({ kafkaJS: { idempotent: true } });
      await p.connect();
      return p;
    })().catch((err: unknown) => {
      this.producer = undefined;
      throw err;
    });
    return this.producer;
  }

  /** Starts the outbox publisher and the live-event consumer once per server process. */
  start(): void {
    if (this.started) {
      return;
    }
    this.started = true;
    void this.outboxLoop();
    void this.consumeLoop();
  }

  private async outboxLoop(): Promise<void> {
    for (;;) {
      try {
        await ensureSchema();
        const producer = await this.getProducer();
        const sent = await publishOutboxBatch(pool(), async (row) => {
          await producer.send({
            topic: row.topic,
            messages: [
              {
                key: row.message_key,
                value: row.payload,
                headers: {
                  ce_specversion: "1.0",
                  ce_id: row.event_id,
                  ce_source: "/vigil/console",
                  ce_type: row.ce_type,
                  ce_time: new Date().toISOString(),
                  "content-type": "application/json",
                },
              },
            ],
          });
        });
        if (sent > 0) {
          continue;
        }
      } catch (err) {
        console.error(
          JSON.stringify({
            level: "warn",
            msg: "console outbox publish failed",
            error: String(err),
          }),
        );
        await sleep(2000);
      }
      await sleep(config().outboxPollMs);
    }
  }

  /** Live events only: a per-process consumer group starting at the latest offset. */
  private async consumeLoop(): Promise<void> {
    for (;;) {
      const consumer = this.kafka().consumer({
        kafkaJS: {
          groupId: `vigil-console-${hostname()}-${process.pid}`,
          fromBeginning: false,
          autoCommit: true,
        },
      });
      try {
        await consumer.connect();
        await consumer.subscribe({ topics: Object.keys(STREAM_TOPICS) });
        await consumer.run({
          eachMessage: async ({ topic, message }) => {
            const evt = toStreamEvent(topic, message.key?.toString(), message.value?.toString());
            if (evt) {
              this.events.emit("event", evt);
            }
          },
        });
        return; // run() resolves once the consumer is running; it keeps going in the background
      } catch (err) {
        console.error(
          JSON.stringify({
            level: "warn",
            msg: "console stream consumer failed",
            error: String(err),
          }),
        );
        await consumer.disconnect().catch(() => undefined);
        await sleep(3000);
      }
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export function kafkaRuntime(): KafkaRuntime {
  g.vigilKafka ??= new KafkaRuntime();
  return g.vigilKafka;
}
