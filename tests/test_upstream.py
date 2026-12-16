import asyncio
import sys
from types import ModuleType

import httpx
import pytest

from app.config import upstream_urls
from app.routing import RoutingPolicy
from app.upstream import UpstreamPool


def test_upstream_urls_default(monkeypatch):
    monkeypatch.delenv("LLM_SERVICE_URLS", raising=False)
    assert upstream_urls() == [
        "http://localhost:9001",
        "http://localhost:9002",
        "http://localhost:9003",
    ]


def test_upstream_urls_env(monkeypatch):
    monkeypatch.setenv("LLM_SERVICE_URLS", "http://a:1, http://b:2")
    assert upstream_urls() == ["http://a:1", "http://b:2"]


def _recording_transport(hits: list[str]) -> httpx.MockTransport:
    async def handler(request: httpx.Request) -> httpx.Response:
        hits.append(f"{request.url.scheme}://{request.url.host}:{request.url.port}")
        return httpx.Response(200, json={"completion": "ok"})

    return httpx.MockTransport(handler)


def test_round_robin_and_passthrough(monkeypatch):
    monkeypatch.delenv("ROUTING_STRATEGY", raising=False)
    hits: list[str] = []
    urls = ["http://u1:9000", "http://u2:9000", "http://u3:9000"]
    pool = UpstreamPool(urls=urls, transport=_recording_transport(hits))

    async def run():
        results = [await pool.forward({"prompt": "p"}) for _ in range(4)]
        await pool.aclose()
        return results

    results = asyncio.run(run())
    assert hits == ["http://u1:9000", "http://u2:9000", "http://u3:9000", "http://u1:9000"]
    assert all(r == (200, {"completion": "ok"}) for r in results)


def test_policy_selected_from_env_observes_every_attempt(monkeypatch):
    events = []
    failure = httpx.ReadTimeout("test timeout")
    urls = ["http://u1:9000", "http://u2:9000", "http://u3:9000"]

    class Policy(RoutingPolicy):
        def pick(self) -> str:
            return self.urls[-1]

        def on_request_start(self, url):
            events.append(("start", url))

        def on_request_end(self, url, latency, error):
            events.append(("end", url, latency, error))

        async def send(self, payload, request_fn):
            assert payload == {"prompt": "p"}
            with pytest.raises(httpx.ReadTimeout):
                await request_fn(self.urls[0], timeout=0.2)
            assert await request_fn(self.urls[1]) == (503, {"detail": "busy"})
            return await super().send(payload, request_fn)

    async def handler(request):
        assert request.url.path == "/v1/completions"
        assert request.content == b'{"prompt":"p"}'
        if request.url.host == "u1":
            assert request.extensions["timeout"]["read"] == 0.2
            raise failure
        assert request.extensions["timeout"]["read"] is None
        if request.url.host == "u2":
            return httpx.Response(503, json={"detail": "busy"})
        return httpx.Response(200, json={"completion": "ok"})

    module = ModuleType("app.routing.test_policy")
    module.Policy = Policy
    monkeypatch.setitem(sys.modules, module.__name__, module)
    monkeypatch.setenv("ROUTING_STRATEGY", "test-policy")
    monkeypatch.setenv("LLM_SERVICE_URLS", ",".join(urls))

    async def run():
        pool = UpstreamPool(transport=httpx.MockTransport(handler))
        try:
            return await pool.forward({"prompt": "p"})
        finally:
            await pool.aclose()

    assert asyncio.run(run()) == (200, {"completion": "ok"})
    assert [event[:2] for event in events] == [
        (phase, url) for url in urls for phase in ("start", "end")
    ]
    assert all(event[2] >= 0 for event in events[1::2])
    assert events[1][3] is failure
    assert isinstance(events[3][3], httpx.HTTPStatusError)
    assert events[3][3].response.status_code == 503
    assert events[5][3] is None


def test_unknown_routing_strategy(monkeypatch):
    monkeypatch.setenv("ROUTING_STRATEGY", "does-not-exist")
    with pytest.raises(ValueError, match="Unknown ROUTING_STRATEGY: 'does-not-exist'"):
        UpstreamPool()


def _timeout_retry_pool(monkeypatch, handler, urls, **env):
    monkeypatch.setenv("ROUTING_STRATEGY", "timeout-retry")
    for key, value in env.items():
        monkeypatch.setenv(f"TIMEOUT_RETRY_{key}", str(value))
    return UpstreamPool(urls=urls, transport=httpx.MockTransport(handler))


def _host(request: httpx.Request) -> str:
    return request.url.host


def test_timeout_retry_retries_slow_attempt_on_different_replica(monkeypatch):
    hits: list[str] = []

    async def handler(request):
        hits.append(_host(request))
        if request.url.host == "u1":
            await asyncio.sleep(1)
        return httpx.Response(200, json={"completion": "ok", "host": request.url.host})

    urls = ["http://u1:9000", "http://u2:9000", "http://u3:9000"]
    pool = _timeout_retry_pool(monkeypatch, handler, urls, ATTEMPT_TIMEOUT_MS=50)

    async def run():
        try:
            return await pool.forward({"prompt": "p"})
        finally:
            await pool.aclose()

    assert asyncio.run(run()) == (200, {"completion": "ok", "host": "u2"})
    assert hits == ["u1", "u2"]


def test_timeout_retry_retries_5xx_and_transport_errors(monkeypatch):
    hits: list[str] = []

    async def handler(request):
        hits.append(_host(request))
        if request.url.host == "u1":
            return httpx.Response(503, json={"detail": "busy"})
        if request.url.host == "u2":
            raise httpx.ConnectError("refused")
        return httpx.Response(200, json={"completion": "ok"})

    urls = ["http://u1:9000", "http://u2:9000", "http://u3:9000"]
    pool = _timeout_retry_pool(monkeypatch, handler, urls)

    async def run():
        try:
            return await pool.forward({"prompt": "p"})
        finally:
            await pool.aclose()

    assert asyncio.run(run()) == (200, {"completion": "ok"})
    assert hits == ["u1", "u2", "u3"]


def test_timeout_retry_does_not_retry_4xx(monkeypatch):
    hits: list[str] = []

    async def handler(request):
        hits.append(_host(request))
        return httpx.Response(422, json={"detail": "bad"})

    pool = _timeout_retry_pool(monkeypatch, handler, ["http://u1:9000", "http://u2:9000"])

    async def run():
        try:
            return await pool.forward({"prompt": "p"})
        finally:
            await pool.aclose()

    assert asyncio.run(run()) == (422, {"detail": "bad"})
    assert hits == ["u1"]


def test_timeout_retry_final_attempt_gets_long_timeout(monkeypatch):
    hits: list[str] = []

    async def handler(request):
        hits.append(_host(request))
        await asyncio.sleep(0.15)
        return httpx.Response(200, json={"completion": "slow"})

    urls = ["http://u1:9000", "http://u2:9000"]
    pool = _timeout_retry_pool(
        monkeypatch, handler, urls, ATTEMPT_TIMEOUT_MS=20, MAX_ATTEMPTS=3, FINAL_TIMEOUT_S=5
    )

    async def run():
        try:
            return await pool.forward({"prompt": "p"})
        finally:
            await pool.aclose()

    assert asyncio.run(run()) == (200, {"completion": "slow"})
    assert hits == ["u1", "u2", "u1"]


def test_timeout_retry_returns_last_5xx_and_raises_last_error(monkeypatch):
    async def busy(request):
        return httpx.Response(503, json={"detail": "busy"})

    async def down(request):
        raise httpx.ConnectError("refused")

    urls = ["http://u1:9000", "http://u2:9000"]

    async def run(handler):
        pool = _timeout_retry_pool(monkeypatch, handler, urls, MAX_ATTEMPTS=2)
        try:
            return await pool.forward({"prompt": "p"})
        finally:
            await pool.aclose()

    assert asyncio.run(run(busy)) == (503, {"detail": "busy"})
    with pytest.raises(httpx.ConnectError):
        asyncio.run(run(down))


def test_timeout_retry_ejects_failing_replica_and_readmits_after_trial(monkeypatch):
    hits: list[str] = []
    healthy = {"u1"}

    async def handler(request):
        hits.append(_host(request))
        if request.url.host == "u1" and "u1" not in healthy:
            return httpx.Response(500, json={"detail": "down"})
        return httpx.Response(200, json={"completion": "ok"})

    urls = ["http://u1:9000", "http://u2:9000", "http://u3:9000"]
    pool = _timeout_retry_pool(monkeypatch, handler, urls, EJECT_AFTER=2, EJECT_COOLDOWN_S=60)
    policy = pool._policy
    clock = [1000.0]
    monkeypatch.setattr("app.routing.timeout_retry.monotonic", lambda: clock[0])

    async def run(n):
        return [await pool.forward({"prompt": "p"}) for _ in range(n)]

    async def scenario():
        try:
            healthy.clear()
            assert all(r[0] == 200 for r in await run(6))
            first_seen = len(hits)
            assert all(r[0] == 200 for r in await run(6))
            assert "u1" not in hits[first_seen:]

            clock[0] += 61
            healthy.add("u1")
            assert all(r[0] == 200 for r in await run(6))
            assert hits[-6:].count("u1") == 2
        finally:
            await pool.aclose()

    asyncio.run(scenario())
    assert policy._state["http://u1:9000"].ejected_until == 0


def test_timeout_retry_failed_trial_reejects_and_only_one_trial_in_flight(monkeypatch):
    urls = ["http://u1:9000", "http://u2:9000"]
    monkeypatch.setenv("TIMEOUT_RETRY_EJECT_COOLDOWN_S", "10")
    from app.routing import load_policy

    policy = load_policy("timeout-retry", urls)
    clock = [0.0]
    monkeypatch.setattr("app.routing.timeout_retry.monotonic", lambda: clock[0])
    for _ in range(policy.eject_after):
        policy._record(urls[0], ok=False)
    assert [policy.pick() for _ in range(4)] == [urls[1]] * 4

    clock[0] = 11
    picks = [policy.pick() for _ in range(4)]
    assert picks.count(urls[0]) == 1
    policy._record(urls[0], ok=False)
    assert policy._state[urls[0]].ejected_until == 21
    assert [policy.pick() for _ in range(4)] == [urls[1]] * 4
