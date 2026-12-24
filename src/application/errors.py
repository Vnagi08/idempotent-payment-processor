"""Failure classification: what the worker should do when handling an event fails.

    TransientError   the outside world is temporarily unavailable (connection lost,
                     timeout). The same event can succeed later  -> retry with backoff.
    PermanentError   the event itself can never succeed (malformed payload, unknown
                     type, breaks a business rule). Retrying only blocks the
                     partition                                   -> dead-letter queue.
    anything else    a bug we did not anticipate. Neither retried nor dead-lettered:
                     the worker stops WITHOUT committing, so the message is
                     redelivered once the bug is fixed.

Adapters translate their library's exceptions into these classes (e.g. the unit of
work turns a lost asyncpg connection into PersistenceUnavailableError), so the
application decides on retries without knowing what an asyncpg or redis-py error
looks like.
"""

from __future__ import annotations

from typing import ClassVar


class ProcessingError(Exception):
    """Base class for classified failures while handling an event."""


class TransientError(ProcessingError):
    """Temporary failure of a dependency; trying again later can succeed."""


class PermanentError(ProcessingError):
    """The event can never be processed successfully; do not retry it."""

    # Recorded in the DLQ's error_type header. None = the class name.
    error_type: ClassVar[str | None] = None


class BusinessRuleViolationError(PermanentError):
    """The event breaks a domain rule (e.g. a second payment for an already paid order)."""


class CrashLoopError(PermanentError):
    """The event crashed the worker on every one of its last N deliveries.

    A poison pill: whatever it triggers is not classified (a bug), so it is never
    committed and would be redelivered forever, blocking its partition. Parking it in
    the DLQ lets the partition move on; the DLQ keeps it for a fix and a replay.
    """

    error_type = "CrashLoop"

    def __init__(self, deliveries: int) -> None:
        super().__init__(
            f"delivered {deliveries} times; the previous {deliveries - 1} deliveries "
            "ended without an outcome (worker crashed). Parked as a poison pill."
        )
        self.deliveries = deliveries


def error_type_of(error: PermanentError) -> str:
    return error.error_type or type(error).__name__


class RetriesExhaustedError(ProcessingError):
    """A transient failure persisted through every allowed attempt.

    Deliberately NOT a PermanentError: the event is probably fine and the dependency
    is still down, so it must not be dead-lettered. The worker stops without
    committing; after a restart the message is redelivered and tried again.
    """

    def __init__(self, attempts: int, last_error: TransientError) -> None:
        super().__init__(f"gave up after {attempts} attempts: {last_error!r}")
        self.attempts = attempts
        self.last_error = last_error
