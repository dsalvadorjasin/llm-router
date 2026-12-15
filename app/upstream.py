import asyncio
import logging
from collections import deque
from contextlib import suppress
from dataclasses import dataclass, field
from itertools import cycle
from statistics import median
from time import monotonic

import httpx

from .config import outlier_ejection_enabled, upstream_urls

logger = logging.getLogger(__name__)

_WINDOW = 9
_MIN_SAMPLES = 5
_FAILURE_LIMIT = 3
_PROBE_INTERVAL = 5
_PROBE_TIMEOUT = 5


@dataclass
class _Replica:
    url: str
    latencies: deque[float] = field(default_factory=lambda: deque(maxlen=_WINDOW))
    failures: int = 0
    ejected: bool = False
    generation: int = 0


class UpstreamPool:
    def __init__(self, urls: list[str] | None = None,
                 transport: httpx.AsyncBaseTransport | None = None):
        self._replicas = [_Replica(url) for url in (urls or upstream_urls())]
        self._rotation = cycle(self._replicas)
        self._client = httpx.AsyncClient(timeout=None, transport=transport)
        self._ejection_enabled = outlier_ejection_enabled()
        self._probe_task: asyncio.Task[None] | None = None

    async def forward(self, payload: dict) -> tuple[int, dict]:
        replica = next(self._rotation)
        while replica.ejected:
            replica = next(self._rotation)
        generation = replica.generation
        start = monotonic()
        try:
            resp = await self._client.post(f"{replica.url}/v1/completions", json=payload)
        except httpx.RequestError:
            self._observe(replica, generation, None)
            raise
        if resp.is_success:
            self._observe(replica, generation, monotonic() - start)
        elif resp.status_code >= 500:
            self._observe(replica, generation, None)
        return resp.status_code, resp.json()

    def _latency_limit(self) -> float:
        reference = min(
            (median(r.latencies) for r in self._replicas
             if not r.ejected and not r.failures and len(r.latencies) >= _MIN_SAMPLES),
            default=float("inf"),
        )
        return max(reference * 2, reference + 0.25)

    def _observe(self, replica: _Replica, generation: int, latency: float | None) -> None:
        if not self._ejection_enabled or generation != replica.generation:
            return
        if latency is None:
            replica.failures += 1
            if replica.failures < _FAILURE_LIMIT:
                return
            reason = "errors"
        else:
            replica.failures = 0
            replica.latencies.append(latency)
            if len(replica.latencies) < _MIN_SAMPLES:
                return
            if median(replica.latencies) <= self._latency_limit():
                return
            reason = "latency"

        if sum(not r.ejected for r in self._replicas) <= 1:
            return
        replica.ejected = True
        replica.generation += 1
        logger.info("outlier_ejected replica=%s reason=%s", replica.url, reason)
        if self._probe_task is None or self._probe_task.done():
            self._probe_task = asyncio.create_task(self._probe_loop())

    async def _probe_loop(self) -> None:
        while any(r.ejected for r in self._replicas):
            await asyncio.sleep(_PROBE_INTERVAL)
            await asyncio.gather(*(self._probe(r) for r in self._replicas if r.ejected))

    async def _probe(self, replica: _Replica) -> None:
        try:
            async with asyncio.timeout(_PROBE_TIMEOUT):
                logger.info("outlier_probe method=GET replica=%s", replica.url)
                health = await self._client.get(f"{replica.url}/healthz")
                if not health.is_success:
                    return
                start = monotonic()
                logger.info("outlier_probe method=POST replica=%s", replica.url)
                resp = await self._client.post(
                    f"{replica.url}/v1/completions", json={"prompt": "health probe", "max_tokens": 1}
                )
        except (httpx.RequestError, TimeoutError):
            return
        if resp.is_success and monotonic() - start <= self._latency_limit():
            replica.latencies.clear()
            replica.failures = 0
            replica.ejected = False
            logger.info("outlier_readmitted replica=%s", replica.url)

    async def aclose(self) -> None:
        if self._probe_task is not None:
            self._probe_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._probe_task
        await self._client.aclose()
