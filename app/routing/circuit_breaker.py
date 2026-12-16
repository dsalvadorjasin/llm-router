import asyncio
from collections import deque
from dataclasses import dataclass
from itertools import cycle
from os import environ
from time import monotonic

import httpx

from . import RequestFn, RoutingPolicy


@dataclass
class Replica:
    samples: deque[bool]
    open_until: float | None = None
    probing: bool = False
    generation: int = 0


class Policy(RoutingPolicy):
    def __init__(self, urls: list[str]):
        super().__init__(urls)
        self._latency = float(environ.get("CB_LATENCY_SECONDS", "0.45"))
        self._cooldown = float(environ.get("CB_COOLDOWN_SECONDS", "5"))
        self._bad_rate = float(environ.get("CB_BAD_RATE", "0.35"))
        self._attempt_timeout = float(environ.get("CB_ATTEMPT_TIMEOUT_SECONDS", "0.19"))
        self._final_timeout = float(environ.get("CB_FINAL_TIMEOUT_SECONDS", "5"))
        window = int(environ.get("CB_WINDOW", "20"))
        self._min_samples = int(environ.get("CB_MIN_SAMPLES", "5"))
        if not (
            0 < self._latency < float("inf")
            and 0 < self._cooldown < float("inf")
            and 0 < self._bad_rate <= 1
            and 0 <= self._attempt_timeout <= self._final_timeout < float("inf")
            and self._final_timeout > 0
            and 1 <= self._min_samples <= window
        ):
            raise ValueError("Invalid circuit breaker thresholds")
        self._replicas = {url: Replica(deque(maxlen=window)) for url in self.urls}
        self._round_robin = cycle(self.urls)

    def pick(self) -> str:
        return self._pick()

    def _pick(self, avoid: str | None = None) -> str:
        now = monotonic()
        candidates = tuple(self._replicas.items())
        due = [
            (url, replica.open_until)
            for url, replica in candidates
            if replica.open_until is not None and replica.open_until <= now
            and not replica.probing
        ]
        if due and avoid is None:
            return min(due, key=lambda candidate: candidate[1])[0]
        closed = {url for url, replica in candidates if replica.open_until is None}
        if closed - {avoid}:
            closed.discard(avoid)
        if closed:
            return next(url for url in self._round_robin if url in closed)
        return min(
            self.urls,
            key=lambda url: (
                self._replicas[url].probing,
                url == avoid,
                self._replicas[url].open_until,
            ),
        )

    async def send(self, payload: dict, request_fn: RequestFn) -> tuple[int, dict]:
        url = self.pick()
        if not self._attempt_timeout:
            return await self._attempt(url, request_fn)

        for _ in range(2):
            try:
                result = await self._attempt(url, request_fn, self._attempt_timeout)
                if result[0] < 500:
                    return result
            except (TimeoutError, httpx.RequestError):
                pass
            url = self._pick(avoid=url)
        return await self._attempt(url, request_fn, self._final_timeout)

    async def _attempt(
        self, url: str, request_fn: RequestFn, timeout: float | None = None
    ) -> tuple[int, dict]:
        replica = self._replicas[url]
        start = monotonic()
        generation = replica.generation
        open_until = replica.open_until
        probe = open_until is not None and open_until <= start and not replica.probing
        if probe:
            replica.probing = True
        bad = None
        try:
            if timeout is None:
                result = await request_fn(url)
            else:
                result = await asyncio.wait_for(request_fn(url), timeout=timeout)
            bad = result[0] >= 500
            return result
        except Exception:
            bad = True
            raise
        finally:
            if probe:
                replica.probing = False
            if bad is not None and (
                probe or (open_until is None and generation == replica.generation)
            ):
                bad = bad or monotonic() - start >= self._latency
                self._observe(replica, bad, probe)

    def _observe(self, replica: Replica, bad: bool, probe: bool) -> None:
        if probe and not bad:
            replica.open_until = None
            replica.samples.clear()
            return
        replica.samples.append(bad)
        if probe or (
            len(replica.samples) >= self._min_samples
            and sum(replica.samples) / len(replica.samples) >= self._bad_rate
        ):
            replica.open_until = monotonic() + self._cooldown
            replica.generation += 1
