#!/usr/bin/env node
/* global process, console, setTimeout */
// Stand-in for the k6 binary in tests. Behaviour is chosen by a marker in the scenario script:
//   "fake:fail" → exit 107 without a summary; "fake:slow" → sleep 1.5 s first.
// Records its argv next to the scenario script so tests can assert the exact k6 command line.
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

const args = process.argv.slice(2);
const script = readFileSync(args.at(-1), "utf8");
const summary = args[args.indexOf("--summary-export") + 1];
const out = args[args.indexOf("--out") + 1] ?? "";
writeFileSync(join(dirname(args.at(-1)), "argv.json"), JSON.stringify(args));
if (script.includes("fake:slow")) await new Promise((r) => setTimeout(r, 1500));
if (script.includes("fake:fail")) {
  console.error("ERRO[0000] connection refused");
  process.exit(107);
}
if (out.startsWith("csv=")) {
  // 1,234 requests: durations 1.00, 1.25, ... ms in time order, interleaved with other metrics.
  const rows = ["metric_name,timestamp,metric_value,check,error,expected_response,name,status"];
  for (let i = 0; i < 1234; i++) {
    rows.push(`http_reqs,1700000000,1,,,true,GET /x,200`);
    rows.push(`http_req_duration,1700000000,${(1 + i * 0.25).toFixed(4)},,,true,GET /x,200`);
    rows.push(`http_req_waiting,1700000000,0.5,,,true,GET /x,200`);
  }
  writeFileSync(out.slice(4), rows.join("\n") + "\n");
}
writeFileSync(
  summary,
  JSON.stringify({
    metrics: {
      http_reqs: { count: 1234, rate: 20.5 },
      http_req_failed: { passes: 0, fails: 1234, value: 0 },
      checks: { passes: 1234, fails: 0, value: 1 },
      iterations: { count: 1234, rate: 20.5 },
      http_req_duration: {
        avg: 12.3456,
        min: 2,
        med: 10,
        max: 250,
        "p(90)": 30,
        "p(95)": 45,
        "p(99)": 120.4,
      },
    },
  }),
);
