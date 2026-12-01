// Closed-loop, read-heavy shopflow load for perf tuning (perf-agent, Phase 6).
// No think time: every VU always has one request in flight, so concurrency = VUS and the
// database connection pool is what requests queue for when it is too small.
// Run through mcp-tools (load.start_run scenario "shopflow-perf"); or by hand:
//   docker run --rm -i --network vigil_default -e VUS=20 -e DURATION=30s grafana/k6:2.4.0 run - < deploy/k6/shopflow-perf.js
import http from "k6/http";
import { check } from "k6";

const BASE = __ENV.BASE_URL || "http://shopflow:8080";
const CUSTOMERS = 500;

export const options = {
  vus: Number(__ENV.VUS || 20),
  duration: __ENV.DURATION || "30s",
  summaryTrendStats: ["avg", "min", "med", "max", "p(90)", "p(95)", "p(99)"],
};

function customer() {
  return 1 + Math.floor(Math.random() * CUSTOMERS);
}

// Order ids to read: taken from a few customers' listings once, before the measured load.
export function setup() {
  const ids = [];
  for (let c = 1; c <= 5; c++) {
    const res = http.get(`${BASE}/customers/${c * 97}/orders`, { tags: { name: "setup" } });
    if (res.status === 200) {
      for (const o of res.json()) ids.push(o.id);
    }
  }
  return { ids };
}

export default function (data) {
  const r = Math.random();
  if (r < 0.55 || data.ids.length === 0) {
    const res = http.get(`${BASE}/customers/${customer()}/orders`, {
      tags: { name: "GET /customers/{id}/orders" },
    });
    check(res, { "orders listed": (x) => x.status === 200 });
  } else if (r < 0.9) {
    const id = data.ids[Math.floor(Math.random() * data.ids.length)];
    const res = http.get(`${BASE}/orders/${id}`, { tags: { name: "GET /orders/{id}" } });
    check(res, { "order found": (x) => x.status === 200 });
  } else {
    const body = JSON.stringify({
      customerId: customer(),
      items: [
        {
          sku: `SKU-${1 + Math.floor(Math.random() * 1000)}`,
          quantity: 1 + Math.floor(Math.random() * 3),
          unitPrice: 9.99,
        },
      ],
    });
    const res = http.post(`${BASE}/orders`, body, {
      headers: { "Content-Type": "application/json" },
      tags: { name: "POST /orders" },
    });
    check(res, { "order created": (x) => x.status === 201 });
  }
}
