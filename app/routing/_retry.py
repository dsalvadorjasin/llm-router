from collections.abc import Awaitable, Callable


async def send_with_retries(
    pick: Callable[[str | None], str],
    attempt: Callable[[str, float], Awaitable[tuple[int, dict]]],
    *,
    max_attempts: int,
    attempt_timeout: float,
    final_timeout: float,
    retry_errors: tuple[type[Exception], ...],
) -> tuple[int, dict]:
    url = None
    for number in range(max_attempts):
        final = number == max_attempts - 1
        url = pick(url)
        try:
            response = await attempt(url, final_timeout if final else attempt_timeout)
        except retry_errors:
            if final:
                raise
        else:
            if final or response[0] < 500:
                return response
    raise AssertionError("unreachable")
