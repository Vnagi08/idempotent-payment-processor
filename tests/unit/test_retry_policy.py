"""RetryPolicy (pure) and Retrier (with injected sleep/random — no real waiting)."""

from __future__ import annotations

import random

import pytest
from pydantic import ValidationError

from application.errors import (
    BusinessRuleViolationError,
    PermanentError,
    RetriesExhaustedError,
    TransientError,
)
from application.retry import Retrier, RetryPolicy
from infrastructure.config import RetrySettings

POLICY = RetryPolicy(max_attempts=5, base_delay=0.5, max_delay=3.0)


# ------------------------------------------------------------------ backoff values


def test_ceiling_doubles_then_is_capped() -> None:
    assert [POLICY.ceiling(n) for n in range(1, 7)] == [0.5, 1.0, 2.0, 3.0, 3.0, 3.0]


def test_ceiling_does_not_overflow_for_huge_retry_numbers() -> None:
    assert POLICY.ceiling(10_000) == 3.0


def test_full_jitter_scales_the_ceiling() -> None:
    assert POLICY.delay(3, 0.0) == 0.0  # lower bound: retry immediately
    assert POLICY.delay(3, 0.5) == 1.0
    assert POLICY.delay(3, 0.999999) < POLICY.ceiling(3)  # never reaches the ceiling


@pytest.mark.parametrize("retry", [1, 2, 3, 4, 10])
def test_random_jitter_stays_within_bounds(retry: int) -> None:
    rng = random.Random(42)  # noqa: S311 - jitter, not security
    delays = [POLICY.delay(retry, rng.random()) for _ in range(1_000)]

    assert all(0.0 <= d < POLICY.ceiling(retry) for d in delays)
    # Full jitter spreads retries over the whole window, not just near the top.
    assert min(delays) < 0.1 * POLICY.ceiling(retry)
    assert max(delays) > 0.9 * POLICY.ceiling(retry)


def test_worst_case_total_delay_sums_the_ceilings_between_attempts() -> None:
    # 5 attempts -> 4 sleeps: 0.5 + 1 + 2 + 3
    assert POLICY.worst_case_total_delay() == 6.5


@pytest.mark.parametrize(("attempts", "base", "cap"), [(0, 0.5, 1.0), (3, 0.0, 1.0), (3, 2.0, 1.0)])
def test_invalid_policies_are_refused(attempts: int, base: float, cap: float) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(attempts, base, cap)


def test_rand_outside_unit_interval_is_refused() -> None:
    with pytest.raises(ValueError):
        POLICY.delay(1, 1.0)


# ------------------------------------------------------------------ retrier


class Flaky:
    """Fails with `errors` in order, then returns 'ok'. Records attempt numbers."""

    def __init__(self, *errors: Exception) -> None:
        self.errors = list(errors)
        self.attempts: list[int] = []

    async def __call__(self, attempt: int) -> str:
        self.attempts.append(attempt)
        if self.errors:
            raise self.errors.pop(0)
        return "ok"


@pytest.fixture
def sleeps() -> list[float]:
    return []


@pytest.fixture
def retrier(sleeps: list[float]) -> Retrier:
    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    return Retrier(POLICY, sleep=fake_sleep, random=lambda: 0.5)


async def test_succeeds_after_transient_failures(retrier: Retrier, sleeps: list[float]) -> None:
    op = Flaky(TransientError("db down"), TransientError("db down"))

    assert await retrier.run(op, what="test") == "ok"

    assert op.attempts == [1, 2, 3]
    assert sleeps == [0.25, 0.5]  # rand 0.5 x ceilings 0.5, 1.0


async def test_stops_at_max_attempts(retrier: Retrier, sleeps: list[float]) -> None:
    last = TransientError("still down")
    op = Flaky(*[TransientError("down")] * 4, last)

    with pytest.raises(RetriesExhaustedError) as info:
        await retrier.run(op, what="test")

    assert op.attempts == [1, 2, 3, 4, 5]  # exactly max_attempts, no more
    assert len(sleeps) == 4  # no sleep after the final failure
    assert info.value.attempts == 5
    assert info.value.last_error is last


async def test_exhaustion_is_not_a_permanent_error() -> None:
    # Exhausted retries mean "dependency still down", not "bad event": never DLQ'd.
    assert not issubclass(RetriesExhaustedError, PermanentError)
    assert not issubclass(RetriesExhaustedError, TransientError)


@pytest.mark.parametrize(
    "error",
    [
        PermanentError("malformed"),
        BusinessRuleViolationError("second payment"),
        ValueError("unclassified bug"),
    ],
)
async def test_non_transient_errors_are_never_retried(
    retrier: Retrier, sleeps: list[float], error: Exception
) -> None:
    op = Flaky(error)

    with pytest.raises(type(error)):
        await retrier.run(op, what="test")

    assert op.attempts == [1]
    assert sleeps == []


async def test_single_attempt_policy_never_sleeps(sleeps: list[float]) -> None:
    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    retrier = Retrier(RetryPolicy(1, 0.5, 1.0), sleep=fake_sleep)

    with pytest.raises(RetriesExhaustedError):
        await retrier.run(Flaky(TransientError("down")), what="test")
    assert sleeps == []


async def test_retries_are_logged(retrier: Retrier, caplog: pytest.LogCaptureFixture) -> None:
    await retrier.run(Flaky(TransientError("db down")), what="event_id=evt_1")

    assert "transient failure event_id=evt_1 attempt=1/5, retrying in 0.25s" in caplog.text


# ------------------------------------------------------------------ settings


def test_default_settings_are_valid_and_bounded() -> None:
    settings = RetrySettings(_env_file=None)
    policy = settings.policy()

    assert (policy.max_attempts, policy.base_delay, policy.max_delay) == (8, 0.5, 15.0)
    assert policy.worst_case_total_delay() == 45.5  # 0.5+1+2+4+8+15+15


def test_settings_refuse_backoff_longer_than_the_poll_interval_allows() -> None:
    with pytest.raises(ValidationError, match="worst-case total backoff"):
        RetrySettings(_env_file=None, max_attempts=20, max_delay_seconds=60)
