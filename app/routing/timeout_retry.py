"""Per-attempt timeout with retry on a different replica.

Each attempt gets a tight timeout (enforced with asyncio.wait_for so it also
applies to mock transports). On timeout, transport error or HTTP 5xx the
request is retried on another replica; the last attempt gets a generous
timeout so slow-but-alive replicas still answer instead of failing.

Replicas that fail repeatedly are skipped for a cooldown, after which a single
trial request decides whether they come back. Retrying across replicas is only
safe because backend responses (including ``signature``) depend on the prompt
alone, not on the replica that served it.
"""
import asyncio
import os
from dataclasses import dataclass
from itertools import count
from time import monotonic

import httpx

from . import RequestFn, RoutingPolicy
from ._retry import send_with_retries
from .circuit_breaker import ReplicaHealth

_RETRY_ERRORS = (TimeoutError, httpx.TransportError)


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass
class _ReplicaState:
    failures: int = 0
    ejected_until: float = 0.0
    trial_in_flight: bool = False
    generation: int = 0


class Policy(RoutingPolicy):
    def __init__(self, urls: list[str], *, health: ReplicaHealth | None = None):
        super().__init__(urls)
        self.attempt_timeout = _env_float("TIMEOUT_RETRY_ATTEMPT_TIMEOUT_MS", 170) / 1000
        self.final_timeout = _env_float("TIMEOUT_RETRY_FINAL_TIMEOUT_S", 10)
        self.max_attempts = max(1, int(_env_float("TIMEOUT_RETRY_MAX_ATTEMPTS", 4)))
        self._health = health
        if health is None:
            self.eject_after = max(1, int(_env_float("TIMEOUT_RETRY_EJECT_AFTER", 3)))
            self.eject_cooldown = _env_float("TIMEOUT_RETRY_EJECT_COOLDOWN_S", 5)
            self._state = {url: _ReplicaState() for url in self.urls}
        self._counter = count()

    def _available(self, url: str, now: float) -> bool:
        state = self._state[url]
        if state.ejected_until <= 0:
            return True
        return now >= state.ejected_until and not state.trial_in_flight

    def _ordered_urls(self, exclude: str | None) -> tuple[tuple[str, ...], tuple[str, ...]]:
        start = next(self._counter)
        ordered = tuple(self.urls[(start + i) % len(self.urls)] for i in range(len(self.urls)))
        return ordered, tuple(u for u in ordered if u != exclude) or ordered

    def pick(self, exclude: str | None = None) -> str:
        if self._health is None:
            return self._pick_standalone(exclude)[0]
        ordered, others = self._ordered_urls(exclude)
        if exclude is None and (probe := self._health.probe_due()) is not None:
            return probe
        return (
            self._health.closed(others)
            or self._health.closed(ordered)
            or self._health.preferred(others)
        )[0]

    def _pick_standalone(self, exclude: str | None) -> tuple[str, bool]:
        ordered, others = self._ordered_urls(exclude)
        now = monotonic()
        url = next((u for u in others if self._available(u, now)), None)
        if url is None:
            url = next((u for u in ordered if self._available(u, now)), others[0])
        state = self._state[url]
        eligible = self._available(url, now)
        if eligible and state.ejected_until > 0:
            state.trial_in_flight = True
        return url, eligible

    def _record(self, url: str, ok: bool) -> None:
        state = self._state[url]
        was_trial = state.trial_in_flight
        state.trial_in_flight = False
        if ok:
            state.failures = 0
            state.ejected_until = 0.0
            return
        state.failures += 1
        if was_trial or state.failures >= self.eject_after:
            state.ejected_until = monotonic() + self.eject_cooldown
            state.generation += 1

    def _release_trial(self, url: str) -> None:
        self._state[url].trial_in_flight = False

    async def send(self, payload: dict, request_fn: RequestFn) -> tuple[int, dict]:
        track_result = False

        def pick(exclude: str | None) -> str:
            nonlocal track_result
            if self._health is not None:
                return self.pick(exclude)
            url, track_result = self._pick_standalone(exclude)
            return url

        async def attempt(url: str, timeout: float) -> tuple[int, dict]:
            observation = self._health.begin(url) if self._health else None
            generation = self._state[url].generation if track_result else None
            bad = None
            try:
                status, body = await asyncio.wait_for(request_fn(url, timeout=timeout), timeout)
                bad = status >= 500
                return status, body
            except Exception as exc:
                if observation is not None or isinstance(exc, _RETRY_ERRORS):
                    bad = True
                raise
            finally:
                if observation is not None:
                    self._health.finish(observation, bad)
                elif generation is not None and generation == self._state[url].generation:
                    if bad is None:
                        self._release_trial(url)
                    else:
                        self._record(url, ok=not bad)

        return await send_with_retries(
            pick,
            attempt,
            max_attempts=self.max_attempts,
            attempt_timeout=self.attempt_timeout,
            final_timeout=self.final_timeout,
            retry_errors=_RETRY_ERRORS,
        )
