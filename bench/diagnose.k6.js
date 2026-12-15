import http from "k6/http";
import { check, fail } from "k6";
import { Counter, Trend } from "k6/metrics";

const router = __ENV.ROUTER_URL || "http://localhost:8000";
const profiles = {
  generate: { url: `${router}/v1/generate`, replica: "unknown" },
  chat: { url: `${router}/v1/chat`, replica: "unknown" },
  replica1: { url: "http://localhost:9001/v1/completions", replica: "1" },
  replica2: { url: "http://localhost:9002/v1/completions", replica: "2" },
  replica3: { url: "http://localhost:9003/v1/completions", replica: "3" },
};
const profile = __ENV.PROFILE || "generate";
if (!Object.keys(profiles).includes(profile)) {
  throw new Error(`PROFILE must be one of: ${Object.keys(profiles).join(", ")}`);
}
const { url, replica } = profiles[profile];
const direct = replica !== "unknown";
const prompt = "Hello, how are you?";
const headers = { "Content-Type": "application/json" };

const duration = new Trend("diagnostic_duration", true);
const chatForward = new Trend("chat_forward_duration", true);
const chatRemainder = new Trend("chat_remainder_duration", true);
const over2s = new Counter("diagnostic_ge_2s");
const over4s = new Counter("diagnostic_ge_4s");

export const options = {
  scenarios: {
    [profile]: {
      executor: "constant-arrival-rate",
      rate: 10,
      timeUnit: direct ? "3s" : "1s",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: 20,
      gracefulStop: "15s",
    },
  },
  thresholds: {
    checks: ["rate==1"],
    dropped_iterations: ["count==0"],
  },
  summaryTrendStats: ["count", "p(50)", "p(95)", "p(99)", "max"],
};

export function setup() {
  if (profile !== "chat") return;

  const res = http.post(`${router}/v1/conversations`, JSON.stringify({ title: "k6 latency diagnosis" }), { headers });
  if (res.status !== 201 || !res.json("id")) {
    fail(`Conversation creation failed (HTTP ${res.status})`);
  }
  return { conversationID: res.json("id") };
}

export function teardown(data) {
  if (profile !== "chat" || !data) return;

  const res = http.del(`${router}/v1/conversations/${data.conversationID}`);
  if (res.status !== 204) fail(`Conversation cleanup failed (HTTP ${res.status})`);
}

export default function (data) {
  const payload = profile === "chat"
    ? { conversation_id: data.conversationID, message: prompt, max_tokens: 32 }
    : { prompt, max_tokens: 32 };
  const res = http.post(url, JSON.stringify(payload), { headers, tags: { replica } });
  let body;
  try {
    body = res.json();
  } catch (_) {
    body = null;
  }
  const tags = { replica, model: body?.model || "unknown", status: String(res.status) };
  const ms = res.timings.duration;
  duration.add(ms, tags);
  over2s.add(Number(ms >= 2000), tags);
  over4s.add(Number(ms >= 4000), tags);
  if (ms >= 2000) {
    console.log(JSON.stringify({
      profile, ...tags, duration_ms: ms, forward_ms: body?.latency_ms,
      request_id: res.headers["X-Request-Id"],
    }));
  }

  check(res, {
    "status is 200": (r) => r.status === 200,
    "valid completion": () => profile === "chat"
      ? typeof body?.message?.content === "string" && Number.isFinite(body.latency_ms)
      : typeof body?.completion === "string",
  });
  if (profile === "chat" && res.status === 200 && Number.isFinite(body?.latency_ms)) {
    chatForward.add(body.latency_ms, tags);
    chatRemainder.add(ms - body.latency_ms, tags);
  }
}
