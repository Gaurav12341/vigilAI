/**
 * Read-only Kafka access for kafka.* tools, on @confluentinc/kafka-javascript.
 *
 * Read-only by construction: this module creates no producer, and DLQ peeks use an assign-only
 * consumer (no group join, auto-commit off, no commits), so peeking never moves the offsets of
 * the real consumer group or creates a new group on the broker. A unit test checks the source
 * for producer/commit calls.
 */
import { randomUUID } from "node:crypto";
import kafkaJs, { type LibrdKafkaError, type Message } from "@confluentinc/kafka-javascript";
import { ToolError } from "./guards.js";

const { KafkaJS, KafkaConsumer } = kafkaJs;

export interface TopicInfo {
  name: string;
  partitions: number;
  messages: number;
}

export interface PartitionLag {
  topic: string;
  partition: number;
  committed: number | null;
  high: number;
  lag: number;
}

export interface GroupLag {
  groupId: string;
  state: string;
  members: number;
  totalLag: number;
  partitions: PartitionLag[];
}

export interface PeekedMessage {
  partition: number;
  offset: number;
  timestamp: string | null;
  key: string | null;
  headers: Record<string, string>;
  value: string | null;
  valueEncoding: "utf8" | "base64";
}

export interface PartitionRange {
  partition: number;
  low: number;
  high: number;
}

export interface PeekResult {
  partitions: PartitionRange[];
  messages: PeekedMessage[];
}

export interface KafkaReader {
  listTopics(): Promise<TopicInfo[]>;
  consumerLag(groupId?: string, maxGroups?: number): Promise<GroupLag[]>;
  peek(
    topic: string,
    limit: number,
    from: "earliest" | "latest",
    start?: { partition: number; offset: number },
  ): Promise<PeekResult>;
  close(): Promise<void>;
}

type Admin = ReturnType<InstanceType<typeof KafkaJS.Kafka>["admin"]>;

function decode(buf: Buffer | string | null | undefined): {
  text: string | null;
  enc: "utf8" | "base64";
} {
  if (buf === null || buf === undefined) return { text: null, enc: "utf8" };
  if (typeof buf === "string") return { text: buf, enc: "utf8" };
  const text = buf.toString("utf8");
  // Round-trip check: invalid UTF-8 becomes U+FFFD and would silently corrupt the payload.
  return Buffer.from(text, "utf8").equals(buf)
    ? { text, enc: "utf8" }
    : { text: buf.toString("base64"), enc: "base64" };
}

export class ConfluentKafkaReader implements KafkaReader {
  private adminPromise: Promise<Admin> | undefined;

  constructor(
    private readonly bootstrap: string,
    private readonly timeoutMs: number,
  ) {}

  private admin(): Promise<Admin> {
    this.adminPromise ??= (async () => {
      const kafka = new KafkaJS.Kafka({
        kafkaJS: { brokers: this.bootstrap.split(","), logLevel: KafkaJS.logLevel.NOTHING },
      });
      const admin = kafka.admin();
      await admin.connect();
      return admin;
    })().catch((err: unknown) => {
      this.adminPromise = undefined;
      throw new ToolError(
        `kafka unreachable at ${this.bootstrap}: ${err instanceof Error ? err.message : String(err)}`,
      );
    });
    return this.adminPromise;
  }

  private async offsets(admin: Admin, topic: string): Promise<PartitionRange[]> {
    const res = await admin.fetchTopicOffsets(topic, {
      timeout: this.timeoutMs,
      isolationLevel: KafkaJS.IsolationLevel.READ_COMMITTED,
    });
    return res
      .map((p) => ({ partition: p.partition, low: Number(p.low), high: Number(p.high) }))
      .sort((a, b) => a.partition - b.partition);
  }

  async listTopics(): Promise<TopicInfo[]> {
    const admin = await this.admin();
    const meta = await admin.fetchTopicMetadata({ timeout: this.timeoutMs });
    const topics = meta.filter((t) => !t.isInternal && !t.name.startsWith("__"));
    return Promise.all(
      topics.map(async (t) => {
        const ranges = await this.offsets(admin, t.name);
        return {
          name: t.name,
          partitions: t.partitions.length,
          messages: ranges.reduce((n, p) => n + (p.high - p.low), 0),
        };
      }),
    );
  }

  async consumerLag(groupId?: string, maxGroups = 20): Promise<GroupLag[]> {
    const admin = await this.admin();
    let groupIds: string[];
    if (groupId) {
      groupIds = [groupId];
    } else {
      const { groups } = await admin.listGroups({ timeout: this.timeoutMs });
      groupIds = groups.map((g) => g.groupId).slice(0, maxGroups);
    }
    if (groupIds.length === 0) return [];
    const described = await admin.describeGroups(groupIds, { timeout: this.timeoutMs });
    const highCache = new Map<string, PartitionRange[]>();
    const result: GroupLag[] = [];
    for (const g of described.groups) {
      const committed = await admin.fetchOffsets({ groupId: g.groupId, timeout: this.timeoutMs });
      const partitions: PartitionLag[] = [];
      for (const t of committed) {
        let ranges = highCache.get(t.topic);
        if (!ranges) {
          ranges = await this.offsets(admin, t.topic);
          highCache.set(t.topic, ranges);
        }
        for (const p of t.partitions) {
          const range = ranges.find((r) => r.partition === p.partition);
          const high = range?.high ?? 0;
          const off = Number(p.offset);
          const hasCommit = off >= 0;
          partitions.push({
            topic: t.topic,
            partition: p.partition,
            committed: hasCommit ? off : null,
            high,
            lag: hasCommit ? Math.max(0, high - off) : Math.max(0, high - (range?.low ?? 0)),
          });
        }
      }
      result.push({
        groupId: g.groupId,
        state: String(g.state),
        members: g.members.length,
        totalLag: partitions.reduce((n, p) => n + p.lag, 0),
        partitions,
      });
    }
    return result;
  }

  async peek(
    topic: string,
    limit: number,
    from: "earliest" | "latest",
    start?: { partition: number; offset: number },
  ): Promise<PeekResult> {
    const admin = await this.admin();
    const known = await admin.listTopics({ timeout: this.timeoutMs });
    if (!known.includes(topic)) throw new ToolError(`topic ${topic} does not exist`);
    const ranges = await this.offsets(admin, topic);
    // Per partition, the offsets [start, stop) we want to read.
    // With `start`: one partition, [offset, offset + limit) clamped to what is retained.
    const plan = ranges
      .filter((r) => r.high > r.low && (!start || r.partition === start.partition))
      .map((r) => {
        if (start) {
          const begin = Math.min(Math.max(start.offset, r.low), r.high);
          return { partition: r.partition, start: begin, stop: Math.min(r.high, begin + limit) };
        }
        return {
          partition: r.partition,
          start: from === "earliest" ? r.low : Math.max(r.low, r.high - limit),
          stop: from === "earliest" ? Math.min(r.high, r.low + limit) : r.high,
        };
      })
      .filter((p) => p.stop > p.start);
    if (plan.length === 0) return { partitions: ranges, messages: [] };

    const consumer = new KafkaConsumer(
      {
        "bootstrap.servers": this.bootstrap,
        // Required by librdkafka; never used to join or commit (assign-only, no commits).
        "group.id": `vigil-mcp-peek-${randomUUID()}`,
        "enable.auto.commit": false,
        "enable.auto.offset.store": false,
        "allow.auto.create.topics": false,
      },
      {},
    );
    const messages: PeekedMessage[] = [];
    try {
      await new Promise<void>((resolve, reject) => {
        // The typings mark `err` non-null, but librdkafka passes null on success.
        consumer.connect({ timeout: this.timeoutMs }, (err: LibrdKafkaError | null) => {
          if (err) reject(new ToolError(`kafka unreachable: ${err.message}`));
          else resolve();
        });
      });
      consumer.assign(plan.map((p) => ({ topic, partition: p.partition, offset: p.start })));
      const remaining = new Map(plan.map((p) => [p.partition, p.stop]));
      const deadline = Date.now() + this.timeoutMs;
      while (remaining.size > 0 && Date.now() < deadline) {
        const batch = await new Promise<Message[]>((resolve, reject) => {
          consumer.consume(100, (err: LibrdKafkaError | null, msgs) => {
            if (err) reject(new ToolError(`kafka read failed: ${err.message}`));
            else resolve(msgs);
          });
        });
        for (const m of batch) {
          const stop = remaining.get(m.partition);
          if (stop === undefined || m.offset >= stop) continue;
          const headers: Record<string, string> = {};
          for (const h of m.headers ?? []) {
            for (const [k, v] of Object.entries(h)) headers[k] = decode(v).text ?? "";
          }
          const value = decode(m.value);
          messages.push({
            partition: m.partition,
            offset: m.offset,
            timestamp: m.timestamp ? new Date(m.timestamp).toISOString() : null,
            key: decode(m.key).text,
            headers,
            value: value.text,
            valueEncoding: value.enc,
          });
          if (m.offset >= stop - 1) remaining.delete(m.partition);
        }
      }
    } finally {
      await new Promise<void>((resolve) => {
        consumer.disconnect(() => {
          resolve();
        });
      });
    }
    messages.sort((a, b) =>
      from === "latest" && !start
        ? (b.timestamp ?? "").localeCompare(a.timestamp ?? "") || b.offset - a.offset
        : (a.timestamp ?? "").localeCompare(b.timestamp ?? "") || a.offset - b.offset,
    );
    return { partitions: ranges, messages: messages.slice(0, limit) };
  }

  async close(): Promise<void> {
    const pending = this.adminPromise;
    this.adminPromise = undefined;
    if (pending) await (await pending.catch(() => undefined))?.disconnect();
  }
}
