/**
 * kafka.*: topics, consumer lag, a bounded DLQ peek (payloads returned as untrusted data) and
 * schema lookup in Apicurio Registry.
 */
import { z } from "zod";
import type { Config } from "../config.js";
import { matchesPattern, ToolError, wrapUntrusted } from "../guards.js";
import { buildUrl, getJson } from "../http-util.js";
import type { KafkaReader } from "../kafka-client.js";
import type { ToolRegistrar } from "../toolkit.js";

const NAME = /^[A-Za-z0-9._-]{1,200}$/;

export function registerKafkaTools(r: ToolRegistrar, cfg: Config, kafka: KafkaReader): void {
  r.tool({
    name: "kafka.list_topics",
    title: "List Kafka topics",
    description: "List non-internal topics with partition count and retained message count.",
    input: z.object({}),
    handler: async () => {
      const topics = await kafka.listTopics();
      topics.sort((a, b) => a.name.localeCompare(b.name));
      return {
        topics_total: topics.length,
        topics: topics.slice(0, 200),
        dlq_topic_patterns: cfg.DLQ_TOPIC_PATTERNS,
      };
    },
  });

  r.tool({
    name: "kafka.consumer_lag",
    title: "Consumer group lag",
    description:
      "Per-partition lag (high watermark minus committed offset), group state and member count. " +
      "Omit groupId to list all groups. A growing lag with members present suggests a slow " +
      "consumer or downstream; lag with no members suggests the consumer is down.",
    input: z.object({
      groupId: z
        .string()
        .regex(NAME)
        .optional()
        .describe("Consumer group id, e.g. shopflow-fulfillment"),
    }),
    handler: async ({ groupId }) => {
      const groups = await kafka.consumerLag(groupId);
      if (groupId && groups.length === 1 && groups[0]?.state.toLowerCase() === "dead") {
        throw new ToolError(`consumer group ${groupId} does not exist`);
      }
      return { groups_total: groups.length, groups };
    },
  });

  r.tool({
    name: "kafka.peek_dlq",
    title: "Peek a dead-letter topic",
    description:
      "Read up to 50 messages from a dead-letter topic without consuming them (no offsets are " +
      "committed, no consumer group is joined). Returns partition depth plus each message's " +
      "key, headers (including x-* error headers) and payload as UNTRUSTED data. Give partition " +
      "and offset to read [offset, offset+limit) of one partition (sampling a claimed range). Allowed " +
      `topics: ${cfg.DLQ_TOPIC_PATTERNS.join(", ")}.`,
    input: z.object({
      topic: z.string().regex(NAME),
      limit: z.number().int().min(1).max(50).default(20),
      from: z.enum(["latest", "earliest"]).default("latest"),
      partition: z.number().int().min(0).max(10_000).optional(),
      offset: z.number().int().min(0).optional().describe("Start offset; requires partition"),
    }),
    handler: async ({ topic, limit, from, partition, offset }) => {
      if ((partition === undefined) !== (offset === undefined)) {
        throw new ToolError("partition and offset go together");
      }
      if (!matchesPattern(topic, cfg.DLQ_TOPIC_PATTERNS)) {
        throw new ToolError(
          `topic ${topic} is not a dead-letter topic (allowed: ${cfg.DLQ_TOPIC_PATTERNS.join(", ")})`,
        );
      }
      const start =
        partition !== undefined && offset !== undefined ? { partition, offset } : undefined;
      const { partitions, messages } = await kafka.peek(topic, limit, from, start);
      return {
        topic,
        from,
        depth: partitions.reduce((n, p) => n + (p.high - p.low), 0),
        partitions,
        messages_returned: messages.length,
        messages: wrapUntrusted(
          `kafka:${topic}`,
          messages.map((m) => ({
            text: JSON.stringify({ key: m.key, headers: m.headers, value: m.value }),
            meta: {
              partition: m.partition,
              offset: m.offset,
              timestamp: m.timestamp,
              valueEncoding: m.valueEncoding,
            },
          })),
          cfg.MAX_ITEM_BYTES,
        ),
      };
    },
  });

  r.tool({
    name: "kafka.schema_lookup",
    title: "Schema lookup (Apicurio)",
    description:
      "Fetch a JSON Schema from the schema registry. Omit artifactId to list the artifacts in the " +
      `group. Allowed groups: ${cfg.SCHEMA_GROUPS.join(", ")}.`,
    input: z.object({
      group: z
        .string()
        .regex(NAME)
        .default(cfg.SCHEMA_GROUPS[0] ?? "vigil"),
      artifactId: z.string().regex(NAME).optional().describe("e.g. signal.v1"),
      version: z
        .string()
        .regex(/^[A-Za-z0-9._-]{1,50}$/)
        .optional()
        .describe("Version (default: latest)"),
    }),
    handler: async ({ group, artifactId, version }) => {
      if (!cfg.SCHEMA_GROUPS.includes(group)) {
        throw new ToolError(
          `schema group ${group} is not allowed (${cfg.SCHEMA_GROUPS.join(", ")})`,
        );
      }
      const opts = { name: "apicurio", timeoutMs: cfg.UPSTREAM_TIMEOUT_MS };
      const base = `apis/registry/v3/groups/${encodeURIComponent(group)}/artifacts`;
      if (!artifactId) {
        const res = (await getJson(buildUrl(cfg.APICURIO_URL, base, { limit: "100" }), opts)) as {
          artifacts?: { artifactId: string; artifactType?: string; modifiedOn?: string }[];
          count?: number;
        };
        return {
          group,
          count: res.count ?? 0,
          artifacts: (res.artifacts ?? []).map((a) => ({
            artifactId: a.artifactId,
            type: a.artifactType ?? null,
            modifiedOn: a.modifiedOn ?? null,
          })),
        };
      }
      const ver = version ? encodeURIComponent(version) : "branch=latest";
      const path = `${base}/${encodeURIComponent(artifactId)}/versions/${ver}`;
      const meta = (await getJson(buildUrl(cfg.APICURIO_URL, path), opts).catch((e: unknown) => {
        if (e instanceof ToolError && e.message.includes("HTTP 404")) {
          throw new ToolError(`schema ${group}/${artifactId} (${version ?? "latest"}) not found`);
        }
        throw e;
      })) as { version?: string; globalId?: number };
      const schema = await getJson(buildUrl(cfg.APICURIO_URL, `${path}/content`), opts);
      return {
        group,
        artifactId,
        version: meta.version ?? version ?? null,
        globalId: meta.globalId ?? null,
        schema,
      };
    },
  });
}
