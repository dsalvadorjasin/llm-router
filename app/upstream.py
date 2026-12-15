from collections import deque
from itertools import cycle
from math import isfinite
from random import Random
from statistics import median
from time import monotonic

import httpx

from .config import (
    latency_min_weight_share,
    latency_weight_power,
    latency_window,
    routing_strategy,
    upstream_urls,
)


def _floor_probabilities(weights: list[float], floor: float) -> list[float]:
    if floor * len(weights) >= 1:
        return [1 / len(weights)] * len(weights)

    shares = [floor] * len(weights)
    remaining_share = 1.0
    remaining_weight = sum(weights)
    indices = sorted(range(len(weights)), key=weights.__getitem__)
    for i, index in enumerate(indices):
        if weights[index] / remaining_weight * remaining_share >= floor:
            for index in indices[i:]:
                shares[index] = weights[index] / remaining_weight * remaining_share
            break
        remaining_share -= floor
        remaining_weight -= weights[index]
    return shares


class UpstreamPool:
    def __init__(self, urls: list[str] | None = None,
                 transport: httpx.AsyncBaseTransport | None = None, *,
                 strategy: str | None = None,
                 window_size: int | None = None,
                 weight_power: float | None = None,
                 min_weight_share: float | None = None,
                 rng: Random | None = None):
        urls = urls or upstream_urls()
        self._strategy = routing_strategy() if strategy is None else strategy
        if self._strategy == "round_robin":
            self._urls = cycle(urls)
        elif self._strategy == "latency_weighted":
            window_size = latency_window() if window_size is None else window_size
            self._power = latency_weight_power() if weight_power is None else weight_power
            self._floor = (latency_min_weight_share() if min_weight_share is None
                           else min_weight_share)
            if not urls:
                raise ValueError("latency_weighted routing requires an upstream URL")
            if window_size < 1:
                raise ValueError("latency window must be positive")
            if not isfinite(self._power) or self._power < 0:
                raise ValueError("latency weight power must be finite and non-negative")
            if not 0 <= self._floor <= 1:
                raise ValueError("latency minimum weight share must be between 0 and 1")
            self._durations: dict[str, deque[float]] = {
                url: deque(maxlen=window_size) for url in urls
            }
            self._weighted_urls = list(self._durations)
            self._rng = Random() if rng is None else rng
        else:
            raise ValueError(f"unknown routing strategy: {self._strategy!r}")
        self._client = httpx.AsyncClient(timeout=None, transport=transport)

    def _select_weighted(self) -> str:
        for url, durations in self._durations.items():
            if not durations:
                return url
        medians = [max(median(durations), 1e-3) for durations in self._durations.values()]
        fastest = min(medians)
        weights = [(fastest / latency) ** self._power for latency in medians]
        shares = _floor_probabilities(weights, self._floor)
        return self._rng.choices(self._weighted_urls, weights=shares)[0]

    async def forward(self, payload: dict) -> tuple[int, dict]:
        if self._strategy == "round_robin":
            url = next(self._urls)
            resp = await self._client.post(f"{url}/v1/completions", json=payload)
        else:
            url = self._select_weighted()
            start = monotonic()
            resp = await self._client.post(f"{url}/v1/completions", json=payload)
            self._durations[url].append(monotonic() - start)
        return resp.status_code, resp.json()

    async def aclose(self) -> None:
        await self._client.aclose()
