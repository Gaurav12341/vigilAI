/**
 * ConfluentKafkaReader against a real Kafka 4.4 broker (Testcontainers). Proves the DLQ peek is
 * read-only: no offsets move and no consumer group is created.
 */
import { createServer } from "node:net";
import kafkaJs from "@confluentinc/kafka-javascript";
import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { ConfluentKafkaReader } from "../src/kafka-client.js";
import { connect, testConfig, testDeps, type Connected } from "./helpers.js";

const { KafkaJS, KafkaConsumer } = kafkaJs;
type RdErr = kafkaJs.LibrdKafkaError | null;
const DLQ = "shopflow.orders.dlq";
const ORDERS = "shopflow.orders.v1";
const GROUP = "fulfillment-test";

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      srv.close(() => {
        resolve(typeof addr === "object" && addr ? addr.port : 0);
      });
    });
  });
}

let container: StartedTestContainer;
let bootstrap: string;
let reader: ConfluentKafkaReader;
let admin: ReturnType<InstanceType<typeof KafkaJS.Kafka>["admin"]>;
let mcp: Connected;

/** Commits an offset for GROUP without joining it (assign + commit, like a simple consumer). */
async function commitOffset(topic: string, partition: number, offset: number): Promise<void> {
  const c = new KafkaConsumer(
    { "bootstrap.servers": bootstrap, "group.id": GROUP, "enable.auto.commit": false },
    {},
  );
  await new Promise<void>((resolve, reject) => {
    c.connect({}, (err: RdErr) => {
      if (err) reject(new Error(err.message));
      else resolve();
    });
  });
  c.assign([{ topic, partition, offset }]);
  // A fresh broker may not have loaded the group coordinator yet ("Not coordinator" /
  // "Coordinator load in progress" are retriable); retry for up to ~15 s.
  for (let attempt = 0; ; attempt++) {
    try {
      c.commitSync({ topic, partition, offset });
      break;
    } catch (err) {
      if (attempt >= 30 || !/coordinator/i.test(String(err))) throw err;
      await new Promise((r) => setTimeout(r, 500));
    }
  }
  await new Promise<void>((resolve) =>
    c.disconnect(() => {
      resolve();
    }),
  );
}

beforeAll(async () => {
  const port = await freePort();
  container = await new GenericContainer("apache/kafka:4.4.0")
    .withExposedPorts({ container: 9092, host: port })
    .withEnvironment({
      KAFKA_NODE_ID: "1",
      KAFKA_PROCESS_ROLES: "broker,controller",
      KAFKA_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093",
      KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT://localhost:${String(port)}`,
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER",
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@localhost:9093",
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1",
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1",
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1",
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0",
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false",
      KAFKA_HEAP_OPTS: "-Xms256m -Xmx512m",
    })
    .withWaitStrategy(Wait.forLogMessage(/Kafka Server started/))
    .withStartupTimeout(120_000)
    .start();
  bootstrap = `localhost:${String(port)}`;

  const kafka = new KafkaJS.Kafka({
    kafkaJS: { brokers: [bootstrap], logLevel: KafkaJS.logLevel.NOTHING },
  });
  admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({
    topics: [
      { topic: DLQ, numPartitions: 1, replicationFactor: 1 },
      { topic: ORDERS, numPartitions: 2, replicationFactor: 1 },
    ],
  });
  // Test-only producer to seed data; the service under test never produces.
  const producer = kafka.producer();
  await producer.connect();
  await producer.send({
    topic: DLQ,
    messages: Array.from({ length: 30 }, (_, i) => ({
      key: `order-${String(i)}`,
      value:
        i === 29
          ? Buffer.from([0xff, 0xfe, 0x00, 0x01])
          : JSON.stringify({ orderId: i, customer: "c" }),
      headers: {
        "x-error-type": i % 2 ? "SchemaDrift" : "InvalidPayload",
        "x-original-topic": ORDERS,
      },
    })),
  });
  await producer.send({
    topic: ORDERS,
    messages: Array.from({ length: 20 }, (_, i) => ({
      key: `k${String(i)}`,
      value: "{}",
      partition: i % 2,
    })),
  });
  await producer.disconnect();
  await commitOffset(ORDERS, 0, 4); // partition 0 has 10 messages → lag 6

  reader = new ConfluentKafkaReader(bootstrap, 10_000);
  mcp = await connect(testDeps({ cfg: testConfig({ KAFKA_BOOTSTRAP: bootstrap }), kafka: reader }));
}, 180_000);

afterAll(async () => {
  await mcp.close();
  await reader.close();
  await admin.disconnect();
  await container.stop();
});

describe("ConfluentKafkaReader (real broker)", () => {
  it("lists topics with message counts", async () => {
    const topics = await reader.listTopics();
    expect(topics).toEqual(
      expect.arrayContaining([
        { name: DLQ, partitions: 1, messages: 30 },
        { name: ORDERS, partitions: 2, messages: 20 },
      ]),
    );
    expect(topics.some((t) => t.name.startsWith("__"))).toBe(false);
  });

  it("computes consumer lag per partition", async () => {
    const [g] = await reader.consumerLag(GROUP);
    expect(g?.groupId).toBe(GROUP);
    const p0 = g?.partitions.find((p) => p.topic === ORDERS && p.partition === 0);
    expect(p0).toMatchObject({ committed: 4, high: 10, lag: 6 });
  });

  it("peeks the newest messages with headers, base64 for binary payloads", async () => {
    const { partitions, messages } = await reader.peek(DLQ, 10, "latest");
    expect(partitions).toEqual([{ partition: 0, low: 0, high: 30 }]);
    expect(messages.map((m) => m.offset)).toEqual([29, 28, 27, 26, 25, 24, 23, 22, 21, 20]);
    expect(messages[0]).toMatchObject({
      key: "order-29",
      valueEncoding: "base64",
      value: "//4AAQ==",
    });
    expect(messages[1]?.headers).toEqual({
      "x-error-type": "InvalidPayload",
      "x-original-topic": ORDERS,
    });
    expect(JSON.parse(messages[1]?.value ?? "")).toEqual({ orderId: 28, customer: "c" });
  });

  it("peeks from the earliest offset", async () => {
    const { messages } = await reader.peek(DLQ, 3, "earliest");
    expect(messages.map((m) => m.offset)).toEqual([0, 1, 2]);
  });

  it("peeks a window of one partition from a start offset", async () => {
    const { messages } = await reader.peek(DLQ, 4, "latest", { partition: 0, offset: 12 });
    expect(messages.map((m) => m.offset)).toEqual([12, 13, 14, 15]);
    const tail = await reader.peek(DLQ, 10, "latest", { partition: 0, offset: 27 });
    expect(tail.messages.map((m) => m.offset)).toEqual([27, 28, 29]);
  });

  it("rejects an offset without a partition", async () => {
    const r = await mcp.call("kafka.peek_dlq", { topic: DLQ, offset: 3 });
    expect(r.isError).toBe(true);
  });

  it("peeking moves no offsets and creates no consumer group", async () => {
    await reader.peek(DLQ, 50, "earliest");
    const { groups } = await admin.listGroups();
    expect(groups.map((g) => g.groupId)).toEqual([GROUP]);
    const [g] = await reader.consumerLag(GROUP);
    expect(g?.partitions.find((p) => p.partition === 0 && p.topic === ORDERS)?.committed).toBe(4);
  });

  it("is callable end-to-end through the MCP tool", async () => {
    const r = await mcp.call("kafka.peek_dlq", { topic: DLQ, limit: 2 });
    expect(r.isError).toBe(false);
    expect(r.json["depth"]).toBe(30);
    const block = r.json["messages"] as { kind: string; items: { offset: number }[] };
    expect(block.kind).toBe("untrusted_data");
    expect(block.items.map((i) => i.offset)).toEqual([29, 28]);
  });

  it("reports a missing topic", async () => {
    const r = await mcp.call("kafka.peek_dlq", { topic: "nothing.dlq" });
    expect(r.isError).toBe(true);
    expect(r.text).toBe("topic nothing.dlq does not exist");
  });
});
