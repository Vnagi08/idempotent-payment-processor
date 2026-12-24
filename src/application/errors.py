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


class ProcessingError(Exception):
    """Base class for classified failures while handling an event."""


class TransientError(ProcessingError):
    """Temporary failure of a dependency; trying again later can succeed."""


class PermanentError(ProcessingError):
    """The event can never be processed successfully; do not retry it."""


class BusinessRuleViolationError(PermanentError):
    """The event breaks a domain rule (e.g. a second payment for an already paid order)."""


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
