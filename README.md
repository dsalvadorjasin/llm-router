# llm-router

LLM gateway with a built-in playground UI — routes generation requests across a fleet of model backends and serves a chat interface for internal use.

## Prerequisites

- Docker
- [uv](https://docs.astral.sh/uv/)
- Python 3.12
- Node >= 22
- [k6](https://k6.io/)

## Quickstart

In separate terminals:

```bash
make services   # start the backend fleet
make ui         # build the playground frontend
make dev        # start the router (serves the API and the UI)
```

Open http://localhost:8000.

Other targets:

```bash
make bench   # run the k6 load harness
make e2e     # run the Playwright end-to-end UI tests
```

## Upstream routing

Set `LLM_SERVICE_URLS` to a comma-separated list of replica base URLs. The
default points to the three replicas started by `make services`. Set
`ROUTING_STRATEGY` before starting or restarting the router:

| Value | Behavior |
|-------|----------|
| `round-robin` (default) | One attempt, rotating through the configured replicas. |
| `hedging` | Ranks replicas by recent latency. If a response is slow or fails, sends additional attempts and cancels pending losers once a usable response arrives. |
| `circuit-breaker` | Deprioritizes slow or unhealthy replicas and probes their recovery. By default makes up to three sequential attempts on timeout, network error or 5xx. |
| `timeout-retry` | Retries timeouts, transport errors and 5xx on another replica, allowing a longer deadline for the final attempt. Temporarily ejects replicas after consecutive failures. |
| `hedging,circuit-breaker` | Uses the breaker to prioritize replicas, with hedging as the only sender. |
| `circuit-breaker,timeout-retry` | Uses the breaker to prioritize replicas, replacing timeout-retry's consecutive-failure ejection. Timeout-retry is the only sender. |

Either order works in both combinations. They do not use the breaker's
built-in retry loop. Hedging and timeout-retry are alternative senders and
cannot be combined with each other.

Use cross-replica hedging or retries only with replicas verified to return
the same signature for the same prompt.

| Hedging setting (standalone and combined) | Default |
|-------------------------------------------|---------|
| `HEDGE_DELAY_MS` | Unset: adaptive delay from the fastest recent median × multiplier, bounded below by the minimum delay. Set to override with a fixed delay. |
| `HEDGE_DELAY_MULTIPLIER`, `HEDGE_MIN_DELAY_MS`, `HEDGE_FALLBACK_DELAY_MS` | `1.15`, `20`, `150` (fallback before samples exist). |
| `HEDGE_WINDOW` | `50` successful latency samples per replica. |
| `HEDGE_TIMEOUT_MS` | `0` (no per-attempt deadline). |
| `HEDGE_MAX_ATTEMPTS`, `HEDGE_MAX_INFLIGHT_PER_REPLICA`, `HEDGE_MAX_FAILURES` | `3` concurrent attempts per request, at most `2` on one replica per request, stop launching after `6` failures. |

| Circuit breaker setting | Default |
|-------------------------|---------|
| `CB_LATENCY_SECONDS`, `CB_BAD_RATE`, `CB_COOLDOWN_SECONDS` | `0.45` slow-attempt threshold, `0.35` failure/slow rate to open, `5` seconds before recovery probing. |
| `CB_WINDOW`, `CB_MIN_SAMPLES` | `20` observations per replica, at least `5` before opening. |
| `CB_ATTEMPT_TIMEOUT_SECONDS`, `CB_FINAL_TIMEOUT_SECONDS` | **Standalone only:** `0.19` seconds for the first two attempts, `5` for the final attempt. Set the first to `0` to disable timeouts and retries. |

| Timeout-retry setting | Default |
|-----------------------|---------|
| `TIMEOUT_RETRY_ATTEMPT_TIMEOUT_MS`, `TIMEOUT_RETRY_FINAL_TIMEOUT_S` | `170` ms on retryable attempts, `10` seconds for the final attempt. |
| `TIMEOUT_RETRY_MAX_ATTEMPTS` | `4` total attempts. |
| `TIMEOUT_RETRY_EJECT_AFTER`, `TIMEOUT_RETRY_EJECT_COOLDOWN_S` | **Standalone only:** eject after `3` consecutive failures; allow a recovery trial after `5` seconds. |

The router logs attempt totals at shutdown. Extra load is
`(upstream attempts - forwarded requests) / forwarded requests`, counting
started attempts even if the router cancels them.

## API

| Method | Path                                       | Description                              |
|--------|---------------------------------------------|-------------------------------------------|
| POST   | `/v1/generate`                               | Forward a single prompt to the backend fleet |
| POST   | `/v1/chat`                                   | Send a message to a conversation and get a reply |
| GET    | `/v1/info`                                   | App name, version, and available models |
| GET    | `/v1/conversations?q=`                       | List conversations, optionally filtered by title |
| POST   | `/v1/conversations`                          | Create a conversation |
| PATCH  | `/v1/conversations/{id}`                     | Rename and/or pin/unpin a conversation |
| DELETE | `/v1/conversations/{id}`                     | Delete a conversation |
| GET    | `/v1/conversations/{id}/messages?limit=&before=` | List messages in a conversation, with optional pagination |
| GET    | `/v1/conversations/{id}/export`              | Download the conversation as a markdown transcript |

## Layout

- `app/` — FastAPI gateway: generate/chat/info routes, conversation store, markdown export, request logging middleware
- `bench/` — k6 load test script and weighted workload
- `docker-compose.yml` — backend fleet service definitions
- `frontend/` — React + TypeScript playground UI (Vite, Vitest, Testing Library, Playwright)
- `Makefile` — `make services` / `make ui` / `make dev` / `make bench` / `make e2e`
- `pyproject.toml` — Python project and dependencies (uv)
- `scripts/` — helper scripts (e2e stack bootstrap)
- `tests/` — backend unit tests (pytest)
- `uv.lock` — locked Python dependencies
