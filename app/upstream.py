from functools import partial
from time import monotonic

import httpx

from .config import routing_strategy, upstream_urls
from .routing import load_policy


class UpstreamPool:
    def __init__(self, urls: list[str] | None = None,
                 transport: httpx.AsyncBaseTransport | None = None):
        self._policy = load_policy(routing_strategy(), urls or upstream_urls())
        self._client = httpx.AsyncClient(timeout=None, transport=transport)

    async def forward(self, payload: dict) -> tuple[int, dict]:
        return await self._policy.send(payload, partial(self._request, payload))

    async def _request(
        self, payload: dict, url: str, *, timeout: httpx.Timeout | float | None = None
    ) -> tuple[int, dict]:
        self._policy.on_request_start(url)
        start = monotonic()
        error: BaseException | None = None
        try:
            resp = await self._client.post(f"{url}/v1/completions", json=payload, timeout=timeout)
            if resp.status_code >= 500:
                try:
                    resp.raise_for_status()
                except httpx.HTTPStatusError as exc:
                    error = exc
            return resp.status_code, resp.json()
        except BaseException as exc:
            error = exc
            raise
        finally:
            self._policy.on_request_end(url, monotonic() - start, error)

    async def aclose(self) -> None:
        await self._client.aclose()
