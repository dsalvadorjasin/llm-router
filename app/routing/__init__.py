import re
from abc import ABC, abstractmethod
from importlib import import_module
from typing import Protocol

import httpx


class RequestFn(Protocol):
    async def __call__(
        self, url: str, *, timeout: httpx.Timeout | float | None = None
    ) -> tuple[int, dict]: ...


class RoutingPolicy(ABC):
    def __init__(self, urls: list[str]):
        self.urls = tuple(urls)

    @abstractmethod
    def pick(self) -> str: ...

    def on_request_start(self, url: str) -> None:
        pass

    def on_request_end(
        self, url: str, latency: float, error: BaseException | None
    ) -> None:
        """Observe an attempt's duration in seconds and any exception or HTTP 5xx."""

    async def send(self, payload: dict, request_fn: RequestFn) -> tuple[int, dict]:
        return await request_fn(self.pick())


def load_policy(strategy: str, urls: list[str]) -> RoutingPolicy:
    """Load the Policy class from the module matching the strategy name."""
    names = tuple(name.strip() for name in strategy.split(","))
    if len(names) > 1:
        if len(names) == 2 and "circuit-breaker" in names:
            sender = names[1] if names[0] == "circuit-breaker" else names[0]
            if sender in {"hedging", "timeout-retry"}:
                from .circuit_breaker import ReplicaHealth

                module = import_module(f"{__name__}.{sender.replace('-', '_')}")
                return module.Policy(urls, health=ReplicaHealth(urls))
        raise ValueError(f"Unsupported ROUTING_STRATEGY combination: {strategy!r}")
    strategy = names[0]
    if not re.fullmatch(r"[a-z][a-z0-9]*(?:-[a-z0-9]+)*", strategy):
        raise ValueError(f"Unknown ROUTING_STRATEGY: {strategy!r}")
    module_name = f"{__name__}.{strategy.replace('-', '_')}"
    try:
        module = import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name != module_name:
            raise
        raise ValueError(f"Unknown ROUTING_STRATEGY: {strategy!r}") from exc
    return module.Policy(urls)
