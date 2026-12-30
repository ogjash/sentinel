import http from "k6/http";
import { check } from "k6";

const apiBaseUrl = __ENV.API_BASE_URL || "http://api:8000";
const runId = __ENV.RUN_ID || `${Date.now()}-${Math.random().toString(36).slice(2)}`;

export const options = {
  scenarios: {
    continuous_payments: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || "5"),
      timeUnit: "1s",
      duration: __ENV.DURATION || "3m",
      preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || "5"),
      maxVUs: Number(__ENV.MAX_VUS || "20"),
    },
  },
  thresholds: {
    checks: ["rate>0.99"],
    http_req_failed: ["rate<0.01"],
    dropped_iterations: ["count==0"],
  },
};

export default function () {
  const idempotencyKey = `load-${runId}-${__VU}-${__ITER}`;
  const response = http.post(
    `${apiBaseUrl}/payments`,
    JSON.stringify({ amount_minor: 1250, currency: "USD" }),
    {
      headers: {
        "Content-Type": "application/json",
        "Idempotency-Key": idempotencyKey,
      },
      tags: { endpoint: "create-payment" },
    },
  );

  check(response, {
    "payment accepted": (result) => result.status === 202,
  });
}
