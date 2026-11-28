// Cross-language conformance: the shared examples in contracts/examples must parse
// with the generated zod schemas and the invalid examples must be rejected.
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { contractSchemas, DiagnosisSchema } from "../src/index.js";

const examples = join(import.meta.dirname, "..", "..", "..", "examples");
const load = (kind: string) =>
  readdirSync(join(examples, kind))
    .filter((f) => f.endsWith(".json"))
    .sort()
    .map((f) => ({
      file: f,
      type: f.split(".")[0] ?? "",
      payload: JSON.parse(readFileSync(join(examples, kind, f), "utf8")) as unknown,
    }));

const schemaFor = (type: string) => {
  const schema = (contractSchemas as Record<string, (typeof contractSchemas)[keyof typeof contractSchemas]>)[type];
  if (!schema) throw new Error(`no generated schema for ${type}`);
  return schema;
};

describe("valid examples", () => {
  it.each(load("valid"))("$file parses and round-trips", ({ type, payload }) => {
    const parsed = schemaFor(type).parse(payload);
    expect(JSON.parse(JSON.stringify(parsed))).toEqual(payload);
  });
});

describe("invalid examples", () => {
  it.each(load("invalid"))("$file is rejected", ({ type, payload }) => {
    expect(schemaFor(type).safeParse(payload).success).toBe(false);
  });
});

describe("strictness", () => {
  it("rejects unknown fields (additionalProperties: false)", () => {
    const valid = JSON.parse(readFileSync(join(examples, "valid", "Diagnosis.json"), "utf8")) as object;
    expect(DiagnosisSchema.safeParse({ ...valid, extra: 1 }).success).toBe(false);
  });
});
