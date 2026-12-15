import asyncio
import logging
from itertools import cycle

import httpx

from .config import upstream_timeouts, upstream_urls

logger = logging.getLogger("llm-router.upstream")


class UpstreamPool:
    def __init__(self, urls: list[str] | None = None,
                 transport: httpx.AsyncBaseTransport | None = None):
        self._urls = tuple(urls or upstream_urls())
        self._starts = cycle(range(len(self._urls)))
        self._attempt_timeout, self._request_budget = upstream_timeouts()
        self._client = httpx.AsyncClient(timeout=self._attempt_timeout, transport=transport)

    async def forward(self, payload: dict) -> tuple[int, dict]:
        start = next(self._starts)
        if self._attempt_timeout is None:
            return await self._post(self._urls[start], payload)

        now = asyncio.get_running_loop().time
        deadline = now() + self._request_budget
        urls = self._urls[start:] + self._urls[:start]
        for attempt, url in enumerate(dict.fromkeys(urls), start=1):
            remaining = deadline - now()
            if remaining <= 0:
                break
            if attempt > 1:
                logger.info("upstream retry reason=timeout attempt=%d", attempt)
            try:
                return await asyncio.wait_for(self._post(url, payload),
                                              timeout=min(self._attempt_timeout, remaining))
            except (TimeoutError, httpx.TimeoutException):
                continue
        return 504, {"detail": "upstream request timed out"}

    async def _post(self, url: str, payload: dict) -> tuple[int, dict]:
        resp = await self._client.post(f"{url}/v1/completions", json=payload)
        return resp.status_code, resp.json()

    async def aclose(self) -> None:
        await self._client.aclose()
