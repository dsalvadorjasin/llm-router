import asyncio
import logging
import os
from itertools import cycle

from . import RequestFn, RoutingPolicy

logger = logging.getLogger(__name__)


class Policy(RoutingPolicy):
    def __init__(self, urls: list[str]):
        super().__init__(urls)
        if not self.urls:
            raise ValueError("Hedging requires at least one upstream URL")
        self._cycle = cycle(self.urls)
        self._hedge_delay = float(os.environ.get("HEDGE_DELAY_MS", "100")) / 1000
        self._attempt_timeout = float(os.environ.get("HEDGE_TIMEOUT_MS", "0")) / 1000
        self.total_requests = 0
        self.hedged_requests = 0

    @property
    def hedge_rate(self) -> float:
        return self.hedged_requests / self.total_requests if self.total_requests else 0.0

    def pick(self) -> str:
        return next(self._cycle)

    def _secondary(self, primary_url: str) -> str | None:
        start = self.urls.index(primary_url)
        for offset in range(1, len(self.urls)):
            url = self.urls[(start + offset) % len(self.urls)]
            if url != primary_url:
                return url
        return None

    async def send(self, payload: dict, request_fn: RequestFn) -> tuple[int, dict]:
        primary_url = self.pick()
        secondary_url = self._secondary(primary_url)
        completion_order: dict[str, int] = {}

        async def attempt(url: str) -> tuple[int, dict]:
            try:
                if self._attempt_timeout > 0:
                    return await asyncio.wait_for(request_fn(url), self._attempt_timeout)
                return await request_fn(url)
            finally:
                completion_order[url] = len(completion_order)

        primary = asyncio.create_task(attempt(primary_url))
        tasks = {primary: primary_url}
        last_response = None
        last_error = None
        try:
            done, pending = await asyncio.wait(
                tasks,
                timeout=self._hedge_delay if secondary_url is not None else None,
                return_when=asyncio.FIRST_COMPLETED,
            )
            while True:
                for task in sorted(done, key=lambda t: completion_order[tasks[t]]):
                    try:
                        response = task.result()
                    except Exception as exc:
                        last_error = exc
                    else:
                        status, body = response
                        if status < 500 and isinstance(body, dict):
                            return response
                        last_response = response

                if secondary_url is not None and len(tasks) == 1:
                    hedge = asyncio.create_task(attempt(secondary_url))
                    tasks[hedge] = secondary_url
                    pending.add(hedge)

                if not pending:
                    if last_response is not None:
                        return last_response
                    assert last_error is not None
                    raise last_error

                done, pending = await asyncio.wait(
                    pending, return_when=asyncio.FIRST_COMPLETED
                )
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.total_requests += 1
            if len(tasks) > 1:
                self.hedged_requests += 1
            if self.total_requests % 100 == 0:
                logger.info(
                    "hedging stats: total=%d hedged=%d hedge_rate=%.6f",
                    self.total_requests,
                    self.hedged_requests,
                    self.hedge_rate,
                )
