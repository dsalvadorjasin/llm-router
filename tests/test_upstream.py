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
def hedging_env(monkeypatch):
    monkeypatch.setenv("ROUTING_STRATEGY", "hedging")
    monkeypatch.setenv("LLM_SERVICE_URLS", "http://u1:9000,http://u2:9000,http://u3:9000")
    monkeypatch.setenv("HEDGE_DELAY_MS", "10")
    monkeypatch.setenv("HEDGE_TIMEOUT_MS", "0")
    return monkeypatch


def _run_hedging(handler, count=1, *, medians=None):
    async def run():
        pool = UpstreamPool(transport=httpx.MockTransport(handler))
        try:
            if medians is not None:
                pool._policy._medians.update(medians)
            payload = {"prompt": "p"}
            results = [await asyncio.wait_for(pool.forward(payload), 2) for _ in range(count)]
            return results, pool._policy
        finally:
            await pool.aclose()

    return asyncio.run(run())


def test_hedging_fast_primary_explores_each_replica_without_a_hedge(hedging_env, caplog):
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        return httpx.Response(200, json={"completion": "ok"})

    with caplog.at_level("INFO", logger="app.routing.hedging"):
        results, policy = _run_hedging(handler, count=100)

    assert results == [(200, {"completion": "ok"})] * 100
    assert hits[:3] == ["u1", "u2", "u3"]
    assert len(hits) == 100
    assert (policy.total_requests, policy.hedged_requests, policy.hedge_rate) == (100, 0, 0.0)
    assert caplog.messages == [
        "hedging stats: total=100 hedged=0 hedge_rate=0.000000 "
        "total_attempts=100 extra_load=0.000000"
    ]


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


@pytest.mark.parametrize("bad_hedge", ["5xx", "invalid-json", "non-dict", "missing-completion"])
def test_hedging_bad_hedge_waits_for_primary(hedging_env, bad_hedge):
    hedging_env.setenv("LLM_SERVICE_URLS", "http://u1:9000,http://u2:9000")
    hedging_env.setenv("HEDGE_MAX_INFLIGHT_PER_REPLICA", "1")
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
        if bad_hedge == "missing-completion":
            return httpx.Response(200, json={"usage": {}})
        return httpx.Response(200, json=["wrong shape"])

    results, _ = _run_hedging(handler)
    assert results == [(200, {"completion": "primary"})]
    assert hits == ["u1", "u2"]


def test_hedging_returns_bad_gateway_if_no_attempt_has_a_completion(hedging_env):
    hedging_env.setenv("LLM_SERVICE_URLS", "http://u1:9000")

    async def handler(request):
        return httpx.Response(200, json={"completion": ""})

    results, _ = _run_hedging(handler)
    assert results == [(502, {"detail": "invalid upstream completion"})]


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


def test_hedging_third_attempt_waits_for_second_delay_and_cancels_both_losers(hedging_env):
    hits = []
    cancelled = []

    async def handler(request):
        host = request.url.host
        hits.append((host, asyncio.get_running_loop().time()))
        if host == "u3":
            return httpx.Response(200, json={"completion": "third"})
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled.append(host)
            raise

    results, policy = _run_hedging(handler)
    assert results == [(200, {"completion": "third"})]
    assert [host for host, _ in hits] == ["u1", "u2", "u3"]
    assert all(following[1] - previous[1] >= 0.009 for previous, following in zip(hits, hits[1:]))
    assert sorted(cancelled) == ["u1", "u2"]
    assert set(policy._medians) == {"http://u3:9000"}
    assert policy.total_attempts == 3
    assert policy.extra_load == 2


@pytest.mark.parametrize(
    ("second_median", "expected_hits"),
    [(0.031, ["u1", "u2", "u1"]), (0.05, ["u1", "u1", "u2"])],
)
def test_hedging_prefers_fast_replicas_and_never_has_three_tries_on_one(
    hedging_env, second_median, expected_hits
):
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        if len(hits) < 3:
            await asyncio.Future()
        return httpx.Response(200, json={"completion": "third"})

    medians = {"http://u1:9000": 0.03, "http://u2:9000": second_median, "http://u3:9000": 0.2}
    results, _ = _run_hedging(handler, medians=medians)
    assert hits == expected_hits
    assert results == [(200, {"completion": "third"})]


def test_hedging_delay_uses_the_fastest_recent_median(hedging_env):
    hedging_env.delenv("HEDGE_DELAY_MS")
    hedging_env.setenv("HEDGE_DELAY_MULTIPLIER", "1.25")
    hedging_env.setenv("HEDGE_MIN_DELAY_MS", "1")

    async def handler(request):
        await asyncio.sleep({"u1": 0.02, "u2": 0.006, "u3": 0.01}[request.url.host])
        return httpx.Response(200, json={"completion": "ok"})

    _, policy = _run_hedging(handler, count=2)
    assert policy._medians["http://u2:9000"] < policy._medians["http://u1:9000"]
    assert policy._hedge_delay() == pytest.approx(policy._medians["http://u2:9000"] * 1.25)


@pytest.mark.parametrize("failure", ["5xx", "malformed", "exception"])
def test_hedging_failure_frees_an_attempt_slot_while_others_are_pending(hedging_env, failure):
    hedging_env.setenv(
        "LLM_SERVICE_URLS", "http://u1:9000,http://u2:9000,http://u3:9000,http://u4:9000"
    )
    hits = []
    third_launched = asyncio.Event()

    async def handler(request):
        host = request.url.host
        hits.append(host)
        if host == "u2":
            await third_launched.wait()
            if failure == "5xx":
                return httpx.Response(503, json={"detail": "busy"})
            if failure == "malformed":
                return httpx.Response(200, json=["wrong shape"])
            raise httpx.ReadError("unavailable")
        if host == "u4":
            return httpx.Response(200, json={"completion": "replacement"})
        if host == "u3":
            third_launched.set()
        await asyncio.Future()

    results, policy = _run_hedging(handler)
    assert hits == ["u1", "u2", "u3", "u4"]
    assert results == [(200, {"completion": "replacement"})]
    assert set(policy._medians) == {"http://u4:9000"}
    assert policy.total_attempts == 4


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


def test_standalone_breaker_uses_primary_picker_and_default_retry_schedule(
    monkeypatch, breaker_clock
):
    monkeypatch.delenv("CB_ATTEMPT_TIMEOUT_SECONDS")
    monkeypatch.delenv("CB_FINAL_TIMEOUT_SECONDS", raising=False)
    hits = []
    deadlines = []
    wait_for = asyncio.wait_for

    async def record_deadline(attempt, timeout):
        deadlines.append(timeout)
        return await wait_for(attempt, timeout)

    async def handler(request):
        host = request.url.host
        hits.append(host)
        if host == "u3":
            return httpx.Response(503, json={"detail": "busy"})
        if host == "u1":
            raise httpx.ReadError("unavailable")
        return httpx.Response(200, json={"host": host})

    async def run():
        pool = UpstreamPool(
            urls=["http://u1", "http://u2", "http://u3"],
            transport=httpx.MockTransport(handler),
        )
        monkeypatch.setattr(pool._policy, "pick", lambda: "http://u3")
        try:
            assert await pool.forward({}) == (200, {"host": "u2"})
        finally:
            await pool.aclose()

    monkeypatch.setattr(circuit_breaker.asyncio, "wait_for", record_deadline)
    asyncio.run(run())
    assert hits == ["u3", "u1", "u2"]
    assert deadlines == [0.19, 0.19, 5.0]


@pytest.mark.parametrize("strategy", ["hedging,circuit-breaker", "circuit-breaker, hedging"])
def test_hedging_with_breaker_prefers_healthy_replicas_and_recovers(
    monkeypatch, breaker_clock, strategy, caplog
):
    monkeypatch.setenv("ROUTING_STRATEGY", strategy)
    monkeypatch.setenv("CB_MIN_SAMPLES", "1")
    monkeypatch.setenv("HEDGE_DELAY_MS", "10")
    monkeypatch.setenv("CB_ATTEMPT_TIMEOUT_SECONDS", "0.001")
    hits = []

    async def handler(request):
        host = request.url.host
        hits.append(host)
        if host == "u1":
            match hits.count("u1"):
                case 1:
                    return httpx.Response(503, json={"detail": "busy"})
                case 2:
                    await asyncio.Future()
        return httpx.Response(200, json={"completion": host})

    async def run():
        urls = ["http://u1", "http://u2"]
        pool = UpstreamPool(urls=urls, transport=httpx.MockTransport(handler))
        try:
            assert await pool.forward({}) == (200, {"completion": "u2"})
            assert await pool.forward({}) == (200, {"completion": "u2"})
            breaker_clock[0] += 5
            assert await pool.forward({}) == (200, {"completion": "u2"})
            assert await pool.forward({}) == (200, {"completion": "u2"})
            breaker_clock[0] += 5
            assert await pool.forward({}) == (200, {"completion": "u1"})
            assert pool._policy._health.closed(tuple(urls)) == tuple(urls)
        finally:
            await pool.aclose()

    with caplog.at_level("INFO", logger="app.upstream"):
        asyncio.run(asyncio.wait_for(run(), 2))
    assert hits == ["u1", "u2", "u2", "u1", "u2", "u2", "u1"]
    assert caplog.messages == [
        f"upstream stats: strategy={strategy} requests=5 attempts=7 "
        "multi_attempt=2 extra_load=0.400000"
    ]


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


@pytest.mark.parametrize("content", [b"", b"<html>Bad gateway</html>"])
def test_timeout_retry_retries_non_json_5xx(monkeypatch, content):
    hits = []

    async def handler(request):
        hits.append(request.url.host)
        if request.url.host == "u1":
            return httpx.Response(502, content=content)
        return httpx.Response(200, json={"completion": "ok"})

    async def run():
        pool = _timeout_retry_pool(monkeypatch, handler, ["http://u1", "http://u2"])
        try:
            return await pool.forward({})
        finally:
            await pool.aclose()

    assert asyncio.run(run()) == (200, {"completion": "ok"})
    assert hits == ["u1", "u2"]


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


def test_timeout_retry_gives_final_deadline_to_only_available_replica(monkeypatch):
    hits = []

    async def handler(request):
        hits.append((request.url.host, request.extensions["timeout"]["read"]))
        if request.url.host == "u1" and len(hits) == 2:
            return httpx.Response(200, json={"completion": "ok"})
        return httpx.Response(503, json={"detail": "busy"})

    async def run():
        urls = ["http://u1", "http://u2"]
        pool = _timeout_retry_pool(
            monkeypatch, handler, urls, MAX_ATTEMPTS=2,
            ATTEMPT_TIMEOUT_MS=100, FINAL_TIMEOUT_S=5, EJECT_AFTER=2,
        )
        pool._policy._record(urls[1], ok=False)
        pool._policy._record(urls[1], ok=False)
        try:
            return await pool.forward({})
        finally:
            await pool.aclose()

    assert asyncio.run(run()) == (200, {"completion": "ok"})
    assert hits == [("u1", 0.1), ("u1", 5.0)]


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


def test_timeout_retry_late_success_does_not_readmit_ejected_replica(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr("app.routing.timeout_retry.monotonic", lambda: clock[0])
    hits = []

    async def run():
        started = asyncio.Event()
        finish = asyncio.Event()

        async def handler(request):
            host = request.url.host
            hits.append(host)
            if host == "u1":
                if hits.count("u1") == 1:
                    started.set()
                    await finish.wait()
                elif hits.count("u1") == 2:
                    return httpx.Response(503, json={"detail": "busy"})
            return httpx.Response(200, json={"completion": host})

        pool = _timeout_retry_pool(
            monkeypatch, handler, ["http://u1", "http://u2"],
            MAX_ATTEMPTS=1, EJECT_AFTER=1, EJECT_COOLDOWN_S=5,
        )
        older = asyncio.create_task(pool.forward({}))
        try:
            await started.wait()
            assert await pool.forward({}) == (200, {"completion": "u2"})
            assert (await pool.forward({}))[0] == 503
            finish.set()
            assert await older == (200, {"completion": "u1"})
            assert await pool.forward({}) == (200, {"completion": "u2"})
            assert await pool.forward({}) == (200, {"completion": "u2"})
            clock[0] += 5
            assert await pool.forward({}) == (200, {"completion": "u2"})
            assert await pool.forward({}) == (200, {"completion": "u1"})
        finally:
            finish.set()
            await asyncio.gather(older, return_exceptions=True)
            await pool.aclose()

    asyncio.run(asyncio.wait_for(run(), 2))
    assert hits == ["u1", "u2", "u1", "u2", "u2", "u2", "u1"]


def test_timeout_retry_with_breaker_uses_one_sender_and_one_health_policy(
    monkeypatch, breaker_clock
):
    monkeypatch.setenv("ROUTING_STRATEGY", "circuit-breaker,timeout-retry")
    monkeypatch.setenv("CB_MIN_SAMPLES", "1")
    monkeypatch.setenv("TIMEOUT_RETRY_ATTEMPT_TIMEOUT_MS", "20")
    monkeypatch.setenv("TIMEOUT_RETRY_EJECT_AFTER", "10")
    hits = []

    async def handler(request):
        assert request.extensions["timeout"]["read"] == 0.02
        host = _host(request)
        hits.append(host)
        if host == "u1" and hits.count("u1") == 1:
            await asyncio.Future()
        return httpx.Response(200, json={"host": host})

    async def run():
        pool = UpstreamPool(
            urls=["http://u1", "http://u2"], transport=httpx.MockTransport(handler)
        )
        try:
            assert await pool.forward({}) == (200, {"host": "u2"})
            assert await pool.forward({}) == (200, {"host": "u2"})
            breaker_clock[0] += 5
            assert await pool.forward({}) == (200, {"host": "u1"})
        finally:
            await pool.aclose()

    asyncio.run(asyncio.wait_for(run(), 2))
    assert hits == ["u1", "u2", "u2", "u1"]


def test_routing_rejects_multiple_senders(monkeypatch):
    monkeypatch.setenv("ROUTING_STRATEGY", "hedging,timeout-retry")
    with pytest.raises(ValueError, match="Unsupported ROUTING_STRATEGY combination"):
        UpstreamPool()
