import random
from collections.abc import Callable
from datetime import timedelta


def backoff_delay(
    attempt: int,
    *,
    base_seconds: float,
    max_seconds: float,
    random_fraction: Callable[[], float] = random.random,
) -> timedelta:
    """How long to wait after the given attempt failed before trying again.

    The delay doubles with each attempt (base, 2 x base, 4 x base...) up to max_seconds, then
    varies by up to 20% either way, but never beyond max_seconds. The randomness spreads out
    deliveries that failed together, so a receiver coming back from an outage is not hit by
    all of them at once.
    """
    nominal = min(max_seconds, base_seconds * 2 ** (attempt - 1))
    jittered = nominal * (0.8 + 0.4 * random_fraction())
    return timedelta(seconds=min(max_seconds, jittered))


def retry_window(max_attempts: int, *, base_seconds: float, max_seconds: float) -> timedelta:
    """How long after its first attempt a delivery's last attempt starts, if every one fails.

    Without the random variation, which makes it up to about 20% shorter. Receivers must
    remember webhook-ids at least this long, and a receiver that is down for longer loses
    deliveries to `failed`, which an operator can replay.
    """
    waits = (
        min(max_seconds, base_seconds * 2 ** (attempt - 1)) for attempt in range(1, max_attempts)
    )
    return timedelta(seconds=sum(waits))


def describe_duration(duration: timedelta) -> str:
    """A rough, readable length of time, such as "24 h", "21 min" or "30 s"."""
    seconds = duration.total_seconds()
    if seconds >= 3600:
        return f"{seconds / 3600:.0f} h"
    if seconds >= 60:
        return f"{seconds / 60:.0f} min"
    return f"{seconds:.0f} s"
