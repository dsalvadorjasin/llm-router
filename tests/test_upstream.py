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


@pytest.fixture
def hedging_env(monkeypatch):
    monkeypatch.setenv("ROUTING_STRATEGY", "hedging")
    monkeypatch.setenv("LLM_SERVICE_URLS", "http://u1:9000,http://u2:9000,http://u3:9000")
    monkeypatch.setenv("HEDGE_DELAY_MS", "10")
    monkeypatch.setenv("HEDGE_TIMEOUT_MS", "0")
    return monkeypatch


def _run_hedging(handler, count=1):
    async def run():
        pool = UpstreamPool(transport=httpx.MockTransport(handler))
        try:
            payload = {"prompt": "p"}
            results = [await asyncio.wait_for(pool.forward(payload), 2) for _ in range(count)]
            return results, pool._policy
        finally:
            await pool.aclose()

    return asyncio.run(run())


def test_hedging_fast_primary_uses_round_robin_without_a_hedge(hedging_env, caplog):
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        return httpx.Response(200, json={"completion": "ok"})

    with caplog.at_level("INFO", logger="app.routing.hedging"):
        results, policy = _run_hedging(handler, count=100)

    assert results == [(200, {"completion": "ok"})] * 100
    assert hits == ["u1", "u2", "u3"] * 33 + ["u1"]
    assert (policy.total_requests, policy.hedged_requests, policy.hedge_rate) == (100, 0, 0.0)
    assert caplog.messages == ["hedging stats: total=100 hedged=0 hedge_rate=0.000000"]


def test_hedging_slow_primary_is_cancelled_when_hedge_wins(hedging_env):
    events = []

    async def handler(request):
        assert request.content == b'{"prompt":"p"}'
        events.append(request.url.host)
        if request.url.host == "u1":
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                await asyncio.sleep(0)
                events.append("primary cancelled")
                raise
        return httpx.Response(200, json={"completion": "hedge"})

    results, policy = _run_hedging(handler)
    assert results == [(200, {"completion": "hedge"})]
    assert events == ["u1", "u2", "primary cancelled"]
    assert (policy.total_requests, policy.hedged_requests, policy.hedge_rate) == (1, 1, 1.0)


@pytest.mark.parametrize("bad_hedge", ["5xx", "invalid-json", "non-dict"])
def test_hedging_bad_hedge_waits_for_primary(hedging_env, bad_hedge):
    hits = []
    hedge_sent = asyncio.Event()

    async def handler(request):
        hits.append(request.url.host)
        if request.url.host == "u1":
            await hedge_sent.wait()
            await asyncio.sleep(0.02)
            return httpx.Response(200, json={"completion": "primary"})
        hedge_sent.set()
        if bad_hedge == "5xx":
            return httpx.Response(503, json={"detail": "busy"})
        if bad_hedge == "invalid-json":
            return httpx.Response(200, content=b"invalid")
        return httpx.Response(200, json=["wrong shape"])

    results, _ = _run_hedging(handler)
    assert results == [(200, {"completion": "primary"})]
    assert hits == ["u1", "u2"]


@pytest.mark.parametrize("primary_failure", ["5xx", "exception"])
def test_hedging_early_primary_failure_launches_hedge_immediately(hedging_env, primary_failure):
    hedging_env.setenv("HEDGE_DELAY_MS", "10000")
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        if request.url.host == "u1":
            if primary_failure == "exception":
                raise httpx.ReadError("primary unavailable")
            return httpx.Response(503, json={"detail": "primary busy"})
        return httpx.Response(200, json={"completion": "hedge"})

    results, _ = _run_hedging(handler)
    assert results == [(200, {"completion": "hedge"})]
    assert hits == ["u1", "u2"]


@pytest.mark.parametrize("hedge_raises", [False, True])
def test_hedging_both_fail_prefers_last_response_over_exceptions(hedging_env, hedge_raises):
    async def handler(request):
        if request.url.host == "u1":
            return httpx.Response(502, json={"detail": "primary failed"})
        if hedge_raises:
            raise httpx.ReadError("hedge unavailable")
        return httpx.Response(503, json={"detail": "hedge failed"})

    expected = (502, {"detail": "primary failed"}) if hedge_raises else (503, {"detail": "hedge failed"})
    results, _ = _run_hedging(handler)
    assert results == [expected]


def test_hedging_both_raise_propagates_last_exception(hedging_env):
    last_error = httpx.ReadError("hedge unavailable")

    async def handler(request):
        if request.url.host == "u1":
            raise httpx.ConnectError("primary unavailable")
        raise last_error

    with pytest.raises(httpx.ReadError) as error:
        _run_hedging(handler)
    assert error.value is last_error


def test_hedging_attempt_timeout_cancels_mock_transport_then_hedges(hedging_env):
    hedging_env.setenv("HEDGE_DELAY_MS", "10000")
    hedging_env.setenv("HEDGE_TIMEOUT_MS", "20")
    events = []

    async def handler(request):
        events.append(request.url.host)
        if request.url.host == "u1":
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                events.append("primary timed out")
                raise
        return httpx.Response(200, json={"completion": "hedge"})

    results, _ = _run_hedging(handler)
    assert results == [(200, {"completion": "hedge"})]
    assert events == ["u1", "primary timed out", "u2"]


def test_hedging_single_replica_waits_past_hedge_delay(hedging_env):
    hedging_env.setenv("LLM_SERVICE_URLS", "http://u1:9000")

    async def handler(request):
        await asyncio.sleep(0.02)
        return httpx.Response(200, json={"completion": "single"})

    results, policy = _run_hedging(handler)
    assert results == [(200, {"completion": "single"})]
    assert policy.hedged_requests == 0


def test_hedging_requires_an_upstream_url(hedging_env):
    hedging_env.setenv("LLM_SERVICE_URLS", "")
    with pytest.raises(ValueError, match="at least one upstream URL"):
        UpstreamPool()
