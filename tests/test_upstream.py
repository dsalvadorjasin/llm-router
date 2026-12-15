import asyncio

import httpx

from app import upstream
from app.config import upstream_urls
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
    monkeypatch.setenv("LLM_HEDGING", "0")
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


def test_hedge_uses_a_different_replica_and_cancels_the_loser(monkeypatch):
    monkeypatch.setenv("LLM_HEDGING", "1")
    monkeypatch.setattr(upstream, "_INITIAL_DELAY", 0.01)
    monkeypatch.setattr(upstream, "_MIN_DELAY", 0.01)
    hits = []
    cancelled = []

    async def handler(request):
        host = request.url.host
        hits.append(host)
        if host == "slow":
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                cancelled.append(host)
                raise
        return httpx.Response(200, json={"completion": host})

    async def run():
        pool = UpstreamPool(["http://slow", "http://fast"], httpx.MockTransport(handler))
        try:
            assert await pool.forward({"prompt": "p"}) == (200, {"completion": "fast"})
            slow, fast = pool._replicas
            assert not slow.samples and not slow.pending
            assert fast.samples
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["slow", "fast"]
    assert cancelled == ["slow"]


def test_bad_hedges_do_not_win_over_the_primary(monkeypatch):
    monkeypatch.setenv("LLM_HEDGING", "1")
    monkeypatch.setattr(upstream, "_INITIAL_DELAY", 0.01)
    monkeypatch.setattr(upstream, "_MIN_DELAY", 0.01)
    hits = []

    async def run():
        malformed_sent = asyncio.Event()

        async def handler(request):
            host = request.url.host
            hits.append(host)
            if host == "primary":
                await malformed_sent.wait()
                return httpx.Response(200, json={"completion": "ok"})
            if host == "error":
                return httpx.Response(503, json={"detail": "overloaded"})
            malformed_sent.set()
            return httpx.Response(200, json={"unexpected": "body"})

        pool = UpstreamPool(["http://primary", "http://error", "http://malformed"],
                            httpx.MockTransport(handler))
        try:
            assert await pool.forward({"prompt": "p"}) == (200, {"completion": "ok"})
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["primary", "error", "malformed"]


def test_attempts_are_capped_even_after_failures(monkeypatch):
    monkeypatch.setenv("LLM_HEDGING", "1")
    monkeypatch.setattr(upstream, "_ATTEMPT_TIMEOUT", 0.02)
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        await asyncio.Future()

    async def run():
        pool = UpstreamPool([f"http://replica{i}" for i in range(4)], httpx.MockTransport(handler))
        try:
            assert await pool.forward({"prompt": "p"}) == (504, {"detail": "upstream timed out"})
        finally:
            await pool.aclose()

    asyncio.run(run())
    assert hits == ["replica0", "replica1", "replica2"]
