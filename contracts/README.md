# Contracts

The single source of truth for every message and agent result that crosses a service or
language boundary. **Never hand-write these DTOs**: edit the schema, run `make contracts`,
commit the regenerated code. CI (`contracts.yml`) fails if generated code is stale.
Contract changes need the project owner's approval (CLAUDE.md §5, §15).

```
schemas/        JSON Schema 2020-12, one file per contract + common.schema.json (shared $defs)
examples/       valid/<Type>.json and invalid/<Type>.<reason>.json, used by all three test suites
codegen/        bundle.mjs → gen-zod.mjs (TS), Vigil.ContractsGen (C#, NJsonSchema),
                datamodel-code-generator (Python); generate.sh runs them all
generated/
  vigil.bundle.json   all definitions in one draft-07 file (input to the generators)
  csharp/             Vigil.Contracts (System.Text.Json POCOs)
  python/             vigil-contracts (Pydantic v2, extra="forbid")
  ts/                 @vigil/contracts (zod 4 schemas + inferred types)
tests/csharp/   C# conformance tests (Python and TS tests live in generated/*/tests)
```

Every inline enum is hoisted to a named type (`<Parent><Property>`, e.g. `ActionResultStatus`),
so the three languages share identical type names.

## Conformance tests

Each language's suite loads `examples/`:

| | Valid examples | Invalid examples |
|---|---|---|
| Python | validate against the **source** schemas (jsonschema) and parse into the Pydantic models; round-trip output re-validates | rejected by schema **and** model |
| TypeScript | parse with zod; round-trip equals the input | rejected by zod |
| C# | deserialize → serialize is semantically identical; output validates against the bundle | rejected by the bundle schema |

Known gap: C# deserialization (System.Text.Json) does not enforce `required` or
`additionalProperties: false`. Services must validate inbound JSON against the schema at the
boundary; that validator is added with the first consumer (Phase 3).

## Kafka topics and CloudEvents

Every Kafka message is a CloudEvents 1.0 event in **binary content mode**: the payload (one
of the contracts below) is the JSON message value, and the attributes travel as Kafka
headers (`ce_specversion`, `ce_id`, `ce_source`, `ce_type`, `ce_time`, `ce_subject`;
`content-type: application/json`). Consumers dedupe on `ce_id`.

| Topic | Contract | `ce_type` | Key | Retention |
|---|---|---|---|---|
| `vigil.signals.v1` | `Signal` | `dev.vigil.signal.v1` | `fingerprint` (no incident exists yet) | 7 days |
| `vigil.incidents.v1` | `IncidentStateChanged` | `dev.vigil.incident-state-changed.v1` | `incidentId` | 30 days |
| `vigil.agent-steps.v1` | `AgentStep` | `dev.vigil.agent-step.v1` | `incidentId` | 30 days |
| `vigil.proposals.v1` | `RemediationProposal` | `dev.vigil.remediation-proposal.v1` | `incidentId` | 30 days |
| `vigil.decisions.v1` | `ApprovalDecision` | `dev.vigil.approval-decision.v1` | `incidentId` | 30 days |
| `vigil.actions.v1` | `ActionResult` | `dev.vigil.action-result.v1` | `incidentId` | 30 days |

All topics: 3 partitions, `cleanup.policy=delete`, created by
`deploy/compose/kafka/create-topics.sh` (auto-create is disabled). Postgres is the durable
system of record; Kafka retention only bounds replay of the event stream.

A2A results (not on Kafka): `Diagnosis` (rca-agent), `DlqFix` (dlq-agent), `ConfigChange`
(perf-agent). A2A inputs: `InvestigationRequest` (rca-agent), `DlqTriageRequest` (dlq-agent).

`make up` registers every schema in Apicurio Registry, group `vigil`, artifact id = file name
without `.schema.json` (e.g. `signal.v1`).
