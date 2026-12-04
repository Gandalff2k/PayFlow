// Load on the merchant API: card payments at a fixed arrival rate (stage 11). Cards are simulator
// PANs (999999…, approving range 00) tokenized through vault in setup, as a checkout page would.
//
//   SCENARIO=steady|ramp|soak|chaos   DURATION (chaos only, e.g. 6m)   RATE (chaos only, per second)
import http from "k6/http";
import { check } from "k6";
import { Counter } from "k6/metrics";

const scenario = __ENV.SCENARIO || "steady";
const paymentsURLs = (__ENV.PAYMENTS_URLS || "http://payments-1:8080,http://payments-2:8080").split(",");
const vaultURL = __ENV.VAULT_URL || "http://vault:8080";
const merchant = __ENV.MERCHANT || "m_load";
const cards = Number(__ENV.CARDS || 2000);
// Through an ingress: the URL is the ingress, the Host header picks the service (stage 12).
const host = __ENV.PAYMENTS_HOST;

const shapes = {
  steady: { executor: "constant-arrival-rate", rate: 200, timeUnit: "1s", duration: "10m", preAllocatedVUs: 400, maxVUs: 1500 },
  ramp: {
    executor: "ramping-arrival-rate", startRate: 50, timeUnit: "1s", preAllocatedVUs: 400, maxVUs: 3000,
    stages: [{ target: 600, duration: "15m" }],
  },
  soak: { executor: "constant-arrival-rate", rate: 150, timeUnit: "1s", duration: "60m", preAllocatedVUs: 300, maxVUs: 1200 },
  chaos: {
    executor: "constant-arrival-rate", rate: Number(__ENV.RATE || 100), timeUnit: "1s", duration: __ENV.DURATION || "6m",
    preAllocatedVUs: 300, maxVUs: 1500,
  },
};

export const options = {
  setupTimeout: "5m",
  summaryTrendStats: ["avg", "med", "p(90)", "p(95)", "p(99)", "max"],
  scenarios: { payments: shapes[scenario] },
  // The targets: p99 under 4 s and almost no errors. A declined payment is an answer, not an
  // error: only 5xx, timeouts and connection errors count.
  thresholds: scenario === "chaos" ? {} : {
    "http_req_duration{name:create}": ["p(99)<4000"],
    "http_req_failed{name:create}": ["rate<0.001"],
  },
};

const outcomes = new Counter("payflow_payment_outcomes");

function luhn(body) {
  let sum = 0;
  const digits = (body + "0").split("").reverse();
  digits.forEach((c, i) => {
    let d = Number(c) * (i % 2 ? 2 : 1);
    sum += d > 9 ? d - 9 : d;
  });
  return body + String((10 - (sum % 10)) % 10);
}

export function setup() {
  const tokens = [];
  for (let i = 0; i < cards; i++) {
    const pan = luhn("99999900" + String(5000000 + i).padStart(7, "0"));
    const res = http.post(`${vaultURL}/v1/cards`, JSON.stringify({ pan, exp_month: 12, exp_year: 2031 }),
      { headers: { "Content-Type": "application/json" } });
    if (res.status === 201 || res.status === 200) tokens.push(res.json("token"));
  }
  if (tokens.length < cards / 2) throw new Error(`vault tokenized only ${tokens.length} cards`);
  // A run id in every key: a second run of the same scenario on the same stack must not replay
  // the first run's keys with other bodies (422 idempotency_key_reused).
  return { tokens, run: Date.now().toString(36) };
}

// The previous request of this VU, so a replay sends the same key with the same body.
let last = null;

export default function (data) {
  // 1 % of requests repeat the previous one: the idempotent replay path.
  let req = last;
  if (!req || Math.random() >= 0.01) {
    const token = data.tokens[Math.floor(Math.random() * data.tokens.length)];
    req = {
      key: `${scenario}-${data.run}-${__VU}-${__ITER}`,
      body: JSON.stringify({ amount: { minor: 500 + Math.floor(Math.random() * 9500), currency: "USD" }, card_token: token }),
    };
  }
  last = req;
  const url = paymentsURLs[__ITER % paymentsURLs.length];
  const res = http.post(`${url}/v1/payments`, req.body, {
    headers: Object.assign(
      { "Content-Type": "application/json", "X-Merchant-Id": merchant, "Idempotency-Key": req.key },
      host ? { Host: host } : {},
    ),
    tags: { name: "create" },
    timeout: "20s",
    responseCallback: http.expectedStatuses(200, 201, 202, 409),
  });
  let status = "error";
  if (res.status >= 200 && res.status < 300) status = res.json("status") || "unknown";
  else if (res.status === 409) status = "in_progress";
  outcomes.add(1, { status });
  check(res, { answered: (r) => r.status > 0 && r.status < 500 });
}
