/**
 * Static guards for the read-only promise (CLAUDE.md §2.2, §7.5): mcp-tools source must not call
 * write APIs, and its RBAC must only grant read verbs on non-sensitive resources.
 */
import { readdirSync, readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { describe, expect, it } from "vitest";

const SRC = resolve(import.meta.dirname, "../src");
const RBAC = resolve(import.meta.dirname, "../../../deploy/kind/rbac/mcp-tools-readonly.yaml");

function sources(dir: string): { file: string; text: string }[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((e) => {
    const p = join(dir, e.name);
    if (e.isDirectory()) return sources(p);
    if (!e.name.endsWith(".ts")) return [];
    // Check code only: strip block comments and line comments (not "://" inside URLs).
    const text = readFileSync(p, "utf8")
      .replace(/\/\*[\s\S]*?\*\//g, "")
      .replace(/(^|[^:])\/\/.*$/gm, "$1");
    return [{ file: p, text }];
  });
}

const FORBIDDEN: [string, RegExp][] = [
  ["Kafka producer", /\.producer\(|new\s+(HighLevel)?Producer\b|createWriteStream/],
  ["Kafka offset commit", /\bcommit(Sync|Offsets)?\s*\(/],
  [
    "Kafka admin writes",
    /\b(createTopics|deleteTopics|deleteGroups|deleteTopicRecords|createPartitions|alterConfigs)\s*\(/,
  ],
  ["Kubernetes writes", /\.(create|replace|patch|delete|deleteCollection)Namespaced\w*\(/],
  ["Kubernetes exec/attach", /\b(Exec|Attach|PortForward)\b/],
  ["HTTP writes", /method:\s*["'](POST|PUT|PATCH|DELETE)["']/],
  ["shopflow admin API", /\/admin\b/],
];

describe("mcp-tools source is read-only", () => {
  const files = sources(SRC);

  it("has source files to check", () => {
    expect(files.length).toBeGreaterThan(5);
  });

  it.each(FORBIDDEN)("never uses %s", (_name, pattern) => {
    const hits = files.filter((f) => pattern.test(f.text)).map((f) => f.file);
    expect(hits).toEqual([]);
  });
});

describe("RBAC manifest", () => {
  const yaml = readFileSync(RBAC, "utf8");

  it("grants only get/list/watch", () => {
    const verbs = [...yaml.matchAll(/verbs:\s*\[([^\]]*)\]/g)].flatMap((m) =>
      (m[1] ?? "").split(",").map((v) => v.trim().replace(/["']/g, "")),
    );
    expect(verbs.length).toBeGreaterThan(0);
    expect(new Set(verbs)).toEqual(new Set(["get", "list", "watch"]));
  });

  it("does not grant secrets, configmaps, exec or wildcards", () => {
    const resources = [...yaml.matchAll(/resources:\s*\[([^\]]*)\]/g)].flatMap((m) =>
      (m[1] ?? "").split(",").map((v) => v.trim().replace(/["']/g, "")),
    );
    for (const bad of [
      "secrets",
      "configmaps",
      "pods/exec",
      "pods/attach",
      "pods/portforward",
      "*",
    ]) {
      expect(resources).not.toContain(bad);
    }
    expect(yaml).not.toMatch(/kind:\s*ClusterRole\b/);
  });
});
