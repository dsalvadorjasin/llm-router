import asyncio

import httpx

from app.config import upstream_timeouts, upstream_urls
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


def test_round_robin_and_passthrough():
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


def test_upstream_timeouts_default_to_disabled(monkeypatch):
    monkeypatch.delenv("LLM_UPSTREAM_ATTEMPT_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("LLM_UPSTREAM_REQUEST_BUDGET_SECONDS", raising=False)
    assert upstream_timeouts() == (None, 3.8)


def test_timeout_retries_another_replica_without_advancing_round_robin(monkeypatch):
    monkeypatch.setenv("LLM_UPSTREAM_ATTEMPT_TIMEOUT_SECONDS", "0.02")
    monkeypatch.setenv("LLM_UPSTREAM_REQUEST_BUDGET_SECONDS", "1")
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        if request.url.host == "slow":
            await asyncio.Event().wait()
        return httpx.Response(200, json={"completion": "ok"})

    async def run():
        pool = UpstreamPool(urls=["http://slow", "http://healthy"],
                            transport=httpx.MockTransport(handler))
        try:
            for _ in range(2):
                assert await pool.forward({"prompt": "p"}) == (200, {"completion": "ok"})
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["slow", "healthy", "healthy"]


def test_overall_budget_returns_504_without_starting_another_attempt(monkeypatch):
    monkeypatch.setenv("LLM_UPSTREAM_ATTEMPT_TIMEOUT_SECONDS", "1")
    monkeypatch.setenv("LLM_UPSTREAM_REQUEST_BUDGET_SECONDS", "0.02")
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        await asyncio.Event().wait()

    async def run():
        pool = UpstreamPool(urls=["http://slow", "http://another"],
                            transport=httpx.MockTransport(handler))
        try:
            assert await pool.forward({"prompt": "p"}) == (504, {"detail": "upstream request timed out"})
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["slow"]


def test_http_503_is_not_retried(monkeypatch):
    monkeypatch.setenv("LLM_UPSTREAM_ATTEMPT_TIMEOUT_SECONDS", "1")
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        return httpx.Response(503, json={"detail": "model overloaded"})

    async def run():
        pool = UpstreamPool(urls=["http://first", "http://another"],
                            transport=httpx.MockTransport(handler))
        try:
            assert await pool.forward({"prompt": "p"}) == (503, {"detail": "model overloaded"})
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["first"]
