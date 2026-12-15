import os

_DEFAULT = "http://localhost:9001,http://localhost:9002,http://localhost:9003"


def upstream_urls() -> list[str]:
    raw = os.environ.get("LLM_SERVICE_URLS", _DEFAULT)
    return [u.strip() for u in raw.split(",") if u.strip()]


def upstream_timeouts() -> tuple[float | None, float]:
    attempt = float(os.environ.get("LLM_UPSTREAM_ATTEMPT_TIMEOUT_SECONDS", "0"))
    budget = float(os.environ.get("LLM_UPSTREAM_REQUEST_BUDGET_SECONDS", "3.8"))
    if not 0 <= attempt < float("inf"):
        raise ValueError("LLM_UPSTREAM_ATTEMPT_TIMEOUT_SECONDS must be finite and non-negative")
    if not 0 < budget < float("inf"):
        raise ValueError("LLM_UPSTREAM_REQUEST_BUDGET_SECONDS must be finite and positive")
    return attempt or None, budget
