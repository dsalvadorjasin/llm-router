import asyncio
from collections import Counter
from random import Random

import httpx
import pytest

from app.config import (
    latency_min_weight_share,
    latency_weight_power,
    latency_window,
    routing_strategy,
    upstream_urls,
)
from app.upstream import UpstreamPool, _floor_probabilities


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


@pytest.mark.parametrize(("key", "read", "default", "override", "expected"), [
    ("LLM_ROUTING_STRATEGY", routing_strategy, "latency_weighted", "round_robin", "round_robin"),
    ("LLM_LATENCY_WINDOW", latency_window, 25, "7", 7),
    ("LLM_LATENCY_WEIGHT_POWER", latency_weight_power, 2.0, "3.5", 3.5),
    ("LLM_LATENCY_MIN_WEIGHT_SHARE", latency_min_weight_share, 0.02, "0.08", 0.08),
])
def test_routing_config(monkeypatch, key, read, default, override, expected):
    monkeypatch.delenv(key, raising=False)
    assert read() == default
    monkeypatch.setenv(key, override)
    assert read() == expected


def _recording_transport(hits: list[str]) -> httpx.MockTransport:
    async def handler(request: httpx.Request) -> httpx.Response:
        hits.append(f"{request.url.scheme}://{request.url.host}:{request.url.port}")
        return httpx.Response(200, json={"completion": "ok"})

    return httpx.MockTransport(handler)


def test_round_robin_and_passthrough():
    hits: list[str] = []
    urls = ["http://u1:9000", "http://u2:9000", "http://u3:9000"]
    pool = UpstreamPool(urls=urls, transport=_recording_transport(hits), strategy="round_robin")

    async def run():
        results = [await pool.forward({"prompt": "p"}) for _ in range(4)]
        await pool.aclose()
        return results

    results = asyncio.run(run())
    assert hits == ["http://u1:9000", "http://u2:9000", "http://u3:9000", "http://u1:9000"]
    assert all(r == (200, {"completion": "ok"}) for r in results)


@pytest.fixture
def latency_pool(monkeypatch):
    now = 0.0
    hits = []
    delays = {"u1": 0.125, "u2": 0.125, "u3": 1.5}
    monkeypatch.setattr("app.upstream.monotonic", lambda: now)

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal now
        hits.append(request.url.host)
        now += delays[request.url.host]
        return httpx.Response(200, json={"completion": "ok"})

    pool = UpstreamPool(
        urls=[f"http://{host}:9000" for host in delays],
        transport=httpx.MockTransport(handler),
        strategy="latency_weighted",
        window_size=5,
        weight_power=2,
        min_weight_share=0.05,
        rng=Random(1),
    )
    return pool, hits, delays


async def _forward_requests(pool, count):
    for _ in range(count):
        assert await pool.forward({"prompt": "p"}) == (200, {"completion": "ok"})


def test_weighted_cold_start_probes_in_order(latency_pool):
    pool, hits, _ = latency_pool

    async def run():
        await _forward_requests(pool, 3)
        await pool.aclose()

    asyncio.run(run())
    assert hits == ["u1", "u2", "u3"]


def test_weighted_selection_favors_fast_replicas_and_retains_slow_probes(latency_pool):
    pool, hits, _ = latency_pool

    async def run():
        await _forward_requests(pool, 5003)
        await pool.aclose()

    asyncio.run(run())
    traffic = Counter(hits[3:])
    assert traffic["u1"] > 2000
    assert traffic["u2"] > 2000
    assert 250 <= traffic["u3"] <= 290


def test_weighted_selection_recovers_when_replica_speeds_up(latency_pool):
    pool, hits, delays = latency_pool

    async def run():
        await _forward_requests(pool, 503)
        slow_count = hits[3:].count("u3")
        delays["u3"] = 0.125
        await _forward_requests(pool, 500)
        await pool.aclose()
        return slow_count

    slow_count = asyncio.run(run())
    assert slow_count < 50
    assert hits[-500:].count("u3") > 100


def test_floor_clamps_redistributed_shares_and_preserves_weight_ratios():
    assert _floor_probabilities([1, 13, 34, 52], 0.13) == pytest.approx(
        [0.13, 0.13, 0.74 * 34 / 86, 0.74 * 52 / 86]
    )
    assert _floor_probabilities([1, 5, 20], 0.4) == pytest.approx([1 / 3] * 3)


def test_weighted_config_requires_upstream_and_positive_window(monkeypatch):
    monkeypatch.setenv("LLM_SERVICE_URLS", "")
    with pytest.raises(ValueError, match="requires an upstream URL"):
        UpstreamPool(strategy="latency_weighted")
    with pytest.raises(ValueError, match="latency window must be positive"):
        UpstreamPool(urls=["http://u1:9000"], strategy="latency_weighted", window_size=0)


def test_weighted_routing_records_completed_error_responses():
    hits = []

    async def handler(request: httpx.Request) -> httpx.Response:
        hits.append(request.url.host)
        return httpx.Response(503, json={"detail": "unavailable"})

    pool = UpstreamPool(
        urls=["http://u1:9000", "http://u2:9000"],
        transport=httpx.MockTransport(handler),
        strategy="latency_weighted",
    )

    async def run():
        for _ in range(2):
            assert await pool.forward({"prompt": "p"}) == (503, {"detail": "unavailable"})
        await pool.aclose()

    asyncio.run(run())
    assert hits == ["u1", "u2"]
