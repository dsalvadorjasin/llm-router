import os

_DEFAULT = "http://localhost:9001,http://localhost:9002,http://localhost:9003"


def upstream_urls() -> list[str]:
    raw = os.environ.get("LLM_SERVICE_URLS", _DEFAULT)
    return [u.strip() for u in raw.split(",") if u.strip()]


def routing_strategy() -> str:
    return os.environ.get("LLM_ROUTING_STRATEGY", "latency_weighted")


def latency_window() -> int:
    return int(os.environ.get("LLM_LATENCY_WINDOW", "25"))


def latency_weight_power() -> float:
    return float(os.environ.get("LLM_LATENCY_WEIGHT_POWER", "2.0"))


def latency_min_weight_share() -> float:
    return float(os.environ.get("LLM_LATENCY_MIN_WEIGHT_SHARE", "0.02"))
