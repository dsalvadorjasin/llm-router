import asyncio

import httpx
import pytest

from app.config import outlier_ejection_enabled, upstream_urls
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


def test_outlier_ejection_is_opt_in(monkeypatch):
    monkeypatch.delenv("LLM_OUTLIER_EJECTION", raising=False)
    assert not outlier_ejection_enabled()
    monkeypatch.setenv("LLM_OUTLIER_EJECTION", "1")
    assert outlier_ejection_enabled()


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


def test_ejects_sustained_latency_outlier_and_probes_for_recovery(monkeypatch):
    monkeypatch.setenv("LLM_OUTLIER_EJECTION", "1")
    now = 0.0
    monkeypatch.setattr("app.upstream.monotonic", lambda: now)
    hits = []
    urls = ["http://u1", "http://u2", "http://u3"]
    delays = {"u1": 0.13, "u2": 0.15, "u3": 2.8}
    health_status = 503

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal now
        host = request.url.host
        hits.append((host, request.url.path))
        if request.url.path == "/healthz":
            return httpx.Response(health_status, json={})
        now += delays[host]
        return httpx.Response(200, json={"completion": "ok"})

    async def run():
        nonlocal health_status
        pool = UpstreamPool(urls=urls, transport=httpx.MockTransport(handler))
        try:
            for _ in range(3):
                await pool.forward({"prompt": "p"})
            delays["u3"] = 0.13
            for _ in range(15):
                await pool.forward({"prompt": "p"})
            assert [host for host, _ in hits] == ["u1", "u2", "u3"] * 6

            delays["u3"] = 1.3
            for _ in range(27):
                await pool.forward({"prompt": "p"})
            hits.clear()
            for _ in range(4):
                await pool.forward({"prompt": "p"})
            assert {host for host, _ in hits} == {"u1", "u2"}
            assert hits[:2] == hits[2:]

            outlier = pool._replicas[2]
            hits.clear()
            await pool._probe(outlier)
            assert hits == [("u3", "/healthz")]
            health_status = 200
            await pool._probe(outlier)
            assert hits[-2:] == [("u3", "/healthz"), ("u3", "/v1/completions")]
            hits.clear()
            for _ in range(3):
                await pool.forward({"prompt": "p"})
            assert {host for host, _ in hits} == {"u1", "u2"}

            delays["u3"] = 0.13
            await pool._probe(outlier)
            hits.clear()
            for _ in range(3):
                await pool.forward({"prompt": "p"})
            assert {host for host, _ in hits} == {"u1", "u2", "u3"}
        finally:
            await pool.aclose()
        assert pool._probe_task is not None and pool._probe_task.done()

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["connect", "5xx"])
def test_ejects_repeated_errors_but_keeps_last_target(monkeypatch, failure):
    monkeypatch.setenv("LLM_OUTLIER_EJECTION", "1")
    hits = []
    failing = {"u2"}

    async def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        hits.append(host)
        if host in failing:
            if failure == "connect":
                raise httpx.ConnectError("connection failed", request=request)
            return httpx.Response(503, json={"detail": "unavailable"})
        return httpx.Response(200, json={"completion": "ok"})

    async def run():
        pool = UpstreamPool(urls=["http://u1", "http://u2"], transport=httpx.MockTransport(handler))

        async def send(expected_failure=False):
            payload = {"prompt": "p"}
            if expected_failure and failure == "connect":
                with pytest.raises(httpx.ConnectError):
                    await pool.forward(payload)
            else:
                status, _ = await pool.forward(payload)
                assert status == (503 if expected_failure else 200)

        try:
            for _ in range(3):
                await send()
                await send(expected_failure=True)
            await send()
            assert hits == ["u1", "u2"] * 3 + ["u1"]

            failing.add("u1")
            for _ in range(4):
                await send(expected_failure=True)
            assert hits[-4:] == ["u1"] * 4
        finally:
            await pool.aclose()

    asyncio.run(run())
