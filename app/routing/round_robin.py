from itertools import cycle

from . import RoutingPolicy


class Policy(RoutingPolicy):
    def __init__(self, urls: list[str]):
        super().__init__(urls)
        self._cycle = cycle(self.urls)

    def pick(self) -> str:
        return next(self._cycle)
