import asyncio
import logging
import os
from collections import deque
from dataclasses import dataclass, field
from itertools import cycle
from statistics import median, quantiles
from time import monotonic

import httpx

from .config import upstream_urls

logger = logging.getLogger("llm-router.upstream")

_INITIAL_DELAY = 0.15
_MIN_DELAY = 0.05
_MAX_DELAY = 0.17
_PROBE_INTERVAL = 10.0
_ATTEMPT_TIMEOUT = 5.0
_MAX_ATTEMPTS = 3

Result = tuple[int, dict]


@dataclass
class _Replica:
    url: str
    samples: deque[float] = field(default_factory=lambda: deque(maxlen=32))
    pending: deque[float] = field(default_factory=deque)
    last_started: float | None = None

    def score(self, now: float) -> float:
        if self.samples:
            return median(self.samples)
        if self.pending:
            return max(_INITIAL_DELAY, now - self.pending[0])
        return _INITIAL_DELAY


class UpstreamPool:
    def __init__(self, urls: list[str] | None = None,
                 transport: httpx.AsyncBaseTransport | None = None):
        urls = urls or upstream_urls()
        self._urls = cycle(urls)
        self._replicas = [_Replica(url) for url in dict.fromkeys(urls)]
        self._hedging = os.environ.get("LLM_HEDGING", "1") == "1"
        self._client = httpx.AsyncClient(timeout=None, transport=transport)

    async def _post(self, url: str, payload: dict) -> Result:
        resp = await self._client.post(f"{url}/v1/completions", json=payload)
        return resp.status_code, resp.json()

    def _select(self, candidates: list[_Replica], now: float) -> _Replica:
        stale = [
            replica for replica in candidates
            if replica.last_started is None or now - replica.last_started >= _PROBE_INTERVAL
        ]
        if stale:
            return min(stale, key=lambda r: r.last_started or 0.0)
        return min(candidates, key=lambda r: (r.score(now), r.last_started or 0.0))

    def _hedge_delay(self) -> float:
        p90s = [
            quantiles(r.samples, n=10, method="inclusive")[-1]
            for r in self._replicas if len(r.samples) >= 5
        ]
        return min(_MAX_DELAY, max(_MIN_DELAY, min(p90s, default=_INITIAL_DELAY)))

    async def _attempt(self, replica: _Replica, payload: dict,
                       started: float, completed: asyncio.Queue[Result]) -> None:
        replica.pending.append(started)
        try:
            status, body = await asyncio.wait_for(self._post(replica.url, payload), _ATTEMPT_TIMEOUT)
            if not isinstance(body, dict) or (status == 200 and not isinstance(body.get("completion"), str)):
                result = (502, {"detail": "invalid upstream response"})
            else:
                result = status, body
                if status == 200:
                    replica.samples.append(monotonic() - started)
        except TimeoutError:
            result = (504, {"detail": "upstream timed out"})
        except (httpx.RequestError, ValueError):
            result = (502, {"detail": "invalid or unavailable upstream response"})
        finally:
            replica.pending.remove(started)
        completed.put_nowait(result)

    async def forward(self, payload: dict) -> Result:
        if not self._hedging:
            return await self._post(next(self._urls), payload)

        candidates = self._replicas.copy()
        limit = min(len(candidates), _MAX_ATTEMPTS)
        completed: asyncio.Queue[Result] = asyncio.Queue()
        attempts = []
        in_flight = 0
        first_failure = None
        delay = self._hedge_delay()
        launch_at = 0.0

        try:
            while in_flight or len(attempts) < limit:
                if len(attempts) < limit and completed.empty() and (
                    not in_flight or monotonic() >= launch_at
                ):
                    started = monotonic()
                    replica = self._select(candidates, started)
                    candidates.remove(replica)
                    if attempts:
                        logger.info("upstream hedge replica=%s", replica.url)
                    replica.last_started = started
                    attempts.append(asyncio.create_task(self._attempt(replica, payload, started, completed)))
                    in_flight += 1
                    launch_at = started + delay

                try:
                    if len(attempts) < limit and completed.empty():
                        async with asyncio.timeout(launch_at - monotonic()):
                            status, body = await completed.get()
                    else:
                        status, body = await completed.get()
                except TimeoutError:
                    continue

                in_flight -= 1
                if status == 200:
                    return status, body
                if first_failure is None:
                    first_failure = status, body

            return first_failure or (502, {"detail": "no upstream replicas configured"})
        finally:
            for attempt in attempts:
                if not attempt.done():
                    attempt.cancel()
            await asyncio.gather(*attempts, return_exceptions=True)

    async def aclose(self) -> None:
        await self._client.aclose()
