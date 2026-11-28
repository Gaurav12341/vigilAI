// Steady background traffic for shopflow (demo, alerts, later perf baselines).
// Run: make traffic DURATION=3m VUS=10
import http from "k6/http";
import { check, sleep } from "k6";

const BASE = __ENV.BASE_URL || "http://shopflow:8080";
const CUSTOMERS = 500;

export const options = {
  vus: Number(__ENV.VUS || 10),
  duration: __ENV.DURATION || "3m",
  // Report only; alerting decides what is "bad", not k6.
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max"],
};

const placed = [];

function customer() {
  return 1 + Math.floor(Math.random() * CUSTOMERS);
}

export default function () {
  const r = Math.random();
  if (r < 0.3 || placed.length === 0) {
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
    if (check(res, { "order created": (x) => x.status === 201 })) {
      placed.push(res.json("id"));
      if (placed.length > 200) placed.shift();
    }
  } else if (r < 0.75) {
    const id = placed[Math.floor(Math.random() * placed.length)];
    const res = http.get(`${BASE}/orders/${id}`, { tags: { name: "GET /orders/{id}" } });
    check(res, { "order found": (x) => x.status === 200 });
  } else {
    const res = http.get(`${BASE}/customers/${customer()}/orders`, {
      tags: { name: "GET /customers/{id}/orders" },
    });
    check(res, { "orders listed": (x) => x.status === 200 });
  }
  sleep(0.2);
}
