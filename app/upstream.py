import logging
from time import monotonic

import httpx

from .config import routing_strategy, upstream_urls
from .routing import load_policy

logger = logging.getLogger(__name__)


class UpstreamPool:
    def __init__(self, urls: list[str] | None = None,
                 transport: httpx.AsyncBaseTransport | None = None):
        self._strategy = routing_strategy()
        self._policy = load_policy(self._strategy, urls or upstream_urls())
        self._client = httpx.AsyncClient(timeout=None, transport=transport)
        self._requests = self._attempts = self._multi_attempt_requests = 0

    async def forward(self, payload: dict) -> tuple[int, dict]:
        attempts = 0

        async def request_fn(
            url: str, *, timeout: httpx.Timeout | float | None = None
        ) -> tuple[int, dict]:
            nonlocal attempts
            attempts += 1
            return await self._request(payload, url, timeout=timeout)

        try:
            return await self._policy.send(payload, request_fn)
        finally:
            self._requests += 1
            self._attempts += attempts
            self._multi_attempt_requests += attempts > 1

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
            try:
                body = resp.json()
            except ValueError:
                if resp.status_code < 500:
                    raise
                body = {"detail": "upstream error"}
            return resp.status_code, body
        except BaseException as exc:
            error = exc
            raise
        finally:
            self._policy.on_request_end(url, monotonic() - start, error)

    async def aclose(self) -> None:
        await self._client.aclose()
        if self._requests:
            logger.info(
                "upstream stats: strategy=%s requests=%d attempts=%d multi_attempt=%d extra_load=%.6f",
                self._strategy, self._requests, self._attempts, self._multi_attempt_requests,
                (self._attempts - self._requests) / self._requests,
            )
