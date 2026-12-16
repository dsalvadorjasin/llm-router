import asyncio
import sys
from types import ModuleType

import httpx
import pytest

from app.config import upstream_urls
from app.routing import RoutingPolicy
from app.routing import circuit_breaker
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


@pytest.fixture
def breaker_clock(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(circuit_breaker, "monotonic", lambda: now[0])
    monkeypatch.setenv("ROUTING_STRATEGY", "circuit-breaker")
    monkeypatch.setenv("CB_LATENCY_SECONDS", "0.5")
    monkeypatch.setenv("CB_COOLDOWN_SECONDS", "5")
    monkeypatch.setenv("CB_BAD_RATE", "1")
    monkeypatch.setenv("CB_ATTEMPT_TIMEOUT_SECONDS", "0")
    monkeypatch.setenv("CB_MIN_SAMPLES", "2")
    monkeypatch.setenv("CB_WINDOW", "2")
    return now


@pytest.mark.parametrize("problem", ["latency", "5xx", "transport"])
def test_circuit_breaker_trips_after_minimum_samples(breaker_clock, problem):
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        if request.url.host == "u1":
            if problem == "latency":
                breaker_clock[0] += 1
            elif problem == "5xx":
                return httpx.Response(503, json={"detail": "busy"})
            else:
                raise httpx.ConnectError("connection refused")
        return httpx.Response(200, json={"completion": "ok"})

    async def run():
        pool = UpstreamPool(urls=["http://u1", "http://u2"], transport=httpx.MockTransport(handler))
        try:
            for index in range(6):
                if problem == "transport" and index in (0, 2):
                    with pytest.raises(httpx.ConnectError):
                        await pool.forward({"prompt": "p"})
                else:
                    status, _ = await pool.forward({"prompt": "p"})
                    assert status == (503 if problem == "5xx" and index in (0, 2) else 200)
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["u1", "u2", "u1", "u2", "u2", "u2"]


def test_circuit_breaker_probes_once_then_reopens_or_closes(monkeypatch, breaker_clock):
    monkeypatch.setenv("CB_MIN_SAMPLES", "1")

    async def run():
        probe_started = asyncio.Event()
        probe_finished = asyncio.Event()
        first_replica_hits = 0

        async def handler(request):
            nonlocal first_replica_hits
            host = request.url.host
            if host == "u1":
                first_replica_hits += 1
                if first_replica_hits == 2:
                    probe_started.set()
                    await probe_finished.wait()
                if first_replica_hits <= 2:
                    return httpx.Response(503, json={"host": host})
            return httpx.Response(200, json={"host": host})

        pool = UpstreamPool(urls=["http://u1", "http://u2"], transport=httpx.MockTransport(handler))
        try:
            assert await pool.forward({}) == (503, {"host": "u1"})
            assert await pool.forward({}) == (200, {"host": "u2"})
            breaker_clock[0] += 5
            probe = asyncio.create_task(pool.forward({}))
            await asyncio.wait_for(probe_started.wait(), 1)
            assert await pool.forward({}) == (200, {"host": "u2"})
            probe_finished.set()
            assert await probe == (503, {"host": "u1"})
            assert await pool.forward({}) == (200, {"host": "u2"})
            breaker_clock[0] += 5
            assert await pool.forward({}) == (200, {"host": "u1"})
            assert await pool.forward({}) == (200, {"host": "u1"})
        finally:
            await pool.aclose()

    asyncio.run(run())


def test_circuit_breaker_falls_back_when_all_replicas_are_open(monkeypatch, breaker_clock):
    monkeypatch.setenv("CB_MIN_SAMPLES", "1")

    async def handler(request):
        return httpx.Response(503, json={"host": request.url.host})

    async def run():
        pool = UpstreamPool(urls=["http://u1", "http://u2"], transport=httpx.MockTransport(handler))
        try:
            assert await pool.forward({}) == (503, {"host": "u1"})
            breaker_clock[0] += 1
            assert await pool.forward({}) == (503, {"host": "u2"})
            assert await pool.forward({}) == (503, {"host": "u1"})
        finally:
            await pool.aclose()

    asyncio.run(run())


def test_circuit_breaker_retries_timeout_and_counts_it_as_failure(monkeypatch, breaker_clock):
    monkeypatch.setenv("CB_MIN_SAMPLES", "1")
    monkeypatch.setenv("CB_ATTEMPT_TIMEOUT_SECONDS", "0.01")
    hits = []

    async def handler(request):
        host = request.url.host
        hits.append(host)
        assert request.content == b'{"prompt":"p"}'
        if host == "u1":
            await asyncio.Event().wait()
        return httpx.Response(200, json={"host": host})

    async def run():
        pool = UpstreamPool(urls=["http://u1", "http://u2"], transport=httpx.MockTransport(handler))
        try:
            assert await pool.forward({"prompt": "p"}) == (200, {"host": "u2"})
            assert await pool.forward({"prompt": "p"}) == (200, {"host": "u2"})
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["u1", "u2", "u2"]


def test_circuit_breaker_retries_failures_up_to_final_attempt(monkeypatch, breaker_clock):
    monkeypatch.setenv("CB_ATTEMPT_TIMEOUT_SECONDS", "0.01")
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        if request.url.host == "u1":
            return httpx.Response(503, json={"detail": "busy"})
        raise httpx.ConnectError("connection refused")

    async def run():
        pool = UpstreamPool(urls=["http://u1", "http://u2"], transport=httpx.MockTransport(handler))
        try:
            assert await pool.forward({}) == (503, {"detail": "busy"})
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["u1", "u2", "u1"]
