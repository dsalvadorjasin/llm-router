import asyncio
import logging
import os
from collections import Counter, deque
from math import inf
from statistics import median

from . import RequestFn, RoutingPolicy
from .circuit_breaker import Observation, ReplicaHealth

logger = logging.getLogger(__name__)
_PROBE_INTERVAL = 64


def _valid(response: tuple[int, dict]) -> bool:
    status, body = response
    if status >= 500 or not isinstance(body, dict):
        return False
    completion = body.get("completion")
    return status != 200 or (isinstance(completion, str) and bool(completion))


class Policy(RoutingPolicy):
    def __init__(self, urls: list[str], *, health: ReplicaHealth | None = None):
        super().__init__(urls)
        if not self.urls:
            raise ValueError("Hedging requires at least one upstream URL")
        fixed_delay = os.environ.get("HEDGE_DELAY_MS")
        self._fixed_delay = float(fixed_delay) / 1000 if fixed_delay is not None else None
        self._attempt_timeout = float(os.environ.get("HEDGE_TIMEOUT_MS", "0")) / 1000
        self._delay_multiplier = float(os.environ.get("HEDGE_DELAY_MULTIPLIER", "1.15"))
        self._min_delay = float(os.environ.get("HEDGE_MIN_DELAY_MS", "20")) / 1000
        self._fallback_delay = float(os.environ.get("HEDGE_FALLBACK_DELAY_MS", "150")) / 1000
        self._max_attempts = min(3, int(os.environ.get("HEDGE_MAX_ATTEMPTS", "3")))
        self._max_inflight = min(2, int(os.environ.get("HEDGE_MAX_INFLIGHT_PER_REPLICA", "2")))
        self._max_failures = int(os.environ.get("HEDGE_MAX_FAILURES", "6"))
        window = int(os.environ.get("HEDGE_WINDOW", "50"))
        if min(window, self._max_attempts, self._max_inflight, self._max_failures) < 1:
            raise ValueError("Hedging window and limits must be positive")
        self._latencies = {url: deque(maxlen=window) for url in self.urls}
        self._health = health
        self._can_hedge = len(self._latencies) > 1
        self._medians: dict[str, float] = {}
        self._next_probe: dict[str, int] = {}
        self._primary_picks = 0
        self.total_requests = 0
        self.hedged_requests = 0
        self.total_attempts = 0

    @property
    def hedge_rate(self) -> float:
        return self.hedged_requests / self.total_requests if self.total_requests else 0.0

    @property
    def extra_load(self) -> float:
        return self.total_attempts / self.total_requests - 1 if self.total_requests else 0.0

    def _hedge_delay(self) -> float:
        if self._fixed_delay is not None:
            return self._fixed_delay
        candidates = self._health.preferred(self.urls) if self._health else self.urls
        fastest = min((self._medians[url] for url in candidates if url in self._medians), default=None)
        if fastest is None:
            return self._fallback_delay
        return max(self._min_delay, fastest * self._delay_multiplier)

    def pick(self) -> str:
        if self._health and (probe := self._health.probe_due()) is not None:
            return probe
        index = self._primary_picks % len(self.urls)
        self._primary_picks += 1
        ordered = self.urls[index:] + self.urls[:index]
        if self._health:
            ordered = self._health.preferred(ordered)
        probe = next(
            (
                url for url in ordered
                if url not in self._medians
                and self._next_probe.get(url, 0) <= self._primary_picks
            ),
            None,
        )
        if probe is not None:
            self._next_probe[probe] = self._primary_picks + _PROBE_INTERVAL
            return probe
        fastest = min((self._medians.get(url, inf) for url in ordered), default=inf)
        return next(url for url in ordered if self._medians.get(url, inf) <= fastest * 1.05)

    def _hedge_target(
        self, primary: str, inflight: Counter[str], failed: set[str]
    ) -> str | None:
        index = self.urls.index(primary) + 1
        ordered = self.urls[index:] + self.urls[:index]
        candidates = tuple(url for url in ordered if url not in failed and inflight[url] < self._max_inflight)
        if self._health:
            candidates = self._health.preferred(candidates)
        return min(
            candidates,
            key=lambda url: (
                self._medians.get(url, inf) * (1 + 0.1 * inflight[url]),
                inflight[url],
            ),
            default=None,
        )

    async def send(self, payload: dict, request_fn: RequestFn) -> tuple[int, dict]:
        primary_url = self.pick()
        loop = asyncio.get_running_loop()
        completion_order: dict[int, int] = {}
        tasks: dict[asyncio.Task, tuple[str, int]] = {}
        pending: set[asyncio.Task] = set()
        inflight: Counter[str] = Counter()
        failed: set[str] = set()
        failures = 0

        async def attempt(url: str, number: int) -> tuple[int, dict]:
            started = loop.time()
            try:
                if self._attempt_timeout > 0:
                    result = await asyncio.wait_for(request_fn(url), self._attempt_timeout)
                else:
                    result = await request_fn(url)
                if _valid(result):
                    samples = self._latencies[url]
                    samples.append(loop.time() - started)
                    self._medians[url] = median(samples)
                return result
            finally:
                completion_order[number] = len(completion_order)

        def observe(task: asyncio.Task, observation: Observation) -> None:
            if task.cancelled():
                bad = None
            elif task.exception() is not None:
                bad = True
            else:
                bad = not _valid(task.result())
            self._health.finish(observation, bad)

        def launch(url: str) -> float:
            number = len(tasks)
            observation = self._health.begin(url) if self._health else None
            task = asyncio.create_task(attempt(url, number))
            if observation is not None:
                task.add_done_callback(lambda completed: observe(completed, observation))
            tasks[task] = (url, number)
            pending.add(task)
            inflight[url] += 1
            return loop.time() + self._hedge_delay()

        hedge_at = launch(primary_url)
        last_response = None
        last_error = None
        try:
            while True:
                target = None
                if (
                    self._can_hedge
                    and len(pending) < self._max_attempts
                    and failures < self._max_failures
                ):
                    target = self._hedge_target(primary_url, inflight, failed)
                if target is not None and not pending:
                    hedge_at = launch(target)
                    continue
                if not pending:
                    if last_response is not None:
                        return last_response
                    assert last_error is not None
                    raise last_error

                done, pending = await asyncio.wait(
                    pending,
                    timeout=None if target is None else max(0, hedge_at - loop.time()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done and target is not None:
                    target = self._hedge_target(primary_url, inflight, failed)
                    if target is not None:
                        hedge_at = launch(target)

                for task in sorted(done, key=lambda t: completion_order[tasks[t][1]]):
                    url, _ = tasks[task]
                    inflight[url] -= 1
                    try:
                        response = task.result()
                    except Exception as exc:
                        last_error = exc
                    else:
                        if _valid(response):
                            return response
                        last_response = (
                            (502, {"detail": "invalid upstream completion"})
                            if response[0] == 200 else response
                        )
                    failed.add(url)
                    failures += 1
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.total_requests += 1
            self.total_attempts += len(tasks)
            if len(tasks) > 1:
                self.hedged_requests += 1
            if self.total_requests % 100 == 0:
                logger.info(
                    "hedging stats: total=%d hedged=%d hedge_rate=%.6f "
                    "total_attempts=%d extra_load=%.6f",
                    self.total_requests,
                    self.hedged_requests,
                    self.hedge_rate,
                    self.total_attempts,
                    self.extra_load,
                )
