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
