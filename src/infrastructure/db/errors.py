"""Which database failures are worth retrying.

Transient = the same transaction can succeed if we simply try again later:
  * the network or server is gone: OSError (refused, reset, DNS failure), timeouts
  * SQLAlchemy noticed the connection died (connection_invalidated), or reports an
    OperationalError / InterfaceError (the DB-API's "operational" problems)
  * Postgres SQLSTATE classes
        08xxx  connection exception          (e.g. 08003 connection does not exist)
        53xxx  insufficient resources        (e.g. 53300 too many connections)
        57Pxx  operator intervention         (admin/crash shutdown, cannot connect now)
    and single codes 40001 serialization failure, 40P01 deadlock, 57014 query canceled.

Everything else (a CHECK violation, a missing table, a syntax error) is a bug or
bad data and would fail again identically, so it is NOT transient.
"""

from __future__ import annotations

from collections.abc import Iterator

from sqlalchemy import exc as sa_exc

TRANSIENT_SQLSTATE_PREFIXES = ("08", "53", "57P")
TRANSIENT_SQLSTATES = frozenset({"40001", "40P01", "57014"})


def _causes(exc: BaseException) -> Iterator[BaseException]:
    """exc, then what it explicitly wraps: SQLAlchemy's `.orig` and `raise ... from`."""
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        yield current
        if isinstance(current, sa_exc.DBAPIError) and isinstance(current.orig, BaseException):
            # With asyncpg: DBAPIError.orig is SQLAlchemy's adapter error, whose
            # __cause__ is the original asyncpg exception (which has `.sqlstate`).
            current = current.orig
        else:
            current = current.__cause__


def is_transient_db_error(exc: BaseException) -> bool:
    for cause in _causes(exc):
        if isinstance(cause, OSError | TimeoutError | sa_exc.TimeoutError):
            return True  # network failure, connect/command timeout, pool checkout timeout
        if isinstance(cause, sa_exc.DisconnectionError):
            return True
        if isinstance(cause, sa_exc.DBAPIError):
            if cause.connection_invalidated:
                return True
            if isinstance(cause, sa_exc.OperationalError | sa_exc.InterfaceError):
                return True
        sqlstate = getattr(cause, "sqlstate", None)
        if isinstance(sqlstate, str) and (
            sqlstate.startswith(TRANSIENT_SQLSTATE_PREFIXES) or sqlstate in TRANSIENT_SQLSTATES
        ):
            return True
    return False
