"""Adapters classify their library's exceptions as transient (retry) or not."""

from __future__ import annotations

import socket
from typing import Any

import pytest
from sqlalchemy import exc as sa_exc

from application.errors import PermanentError, TransientError
from application.ports import (
    DuplicateEventError,
    EventPublishError,
    IdempotencyStoreError,
    PersistenceUnavailableError,
)
from infrastructure.db.errors import is_transient_db_error
from infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork


class PgError(Exception):
    """Stands in for an asyncpg exception: carries a SQLSTATE."""

    def __init__(self, sqlstate: str) -> None:
        super().__init__(f"sqlstate {sqlstate}")
        self.sqlstate = sqlstate


def _wrapped(sqlstate: str, cls: type[sa_exc.DBAPIError] = sa_exc.DBAPIError) -> Exception:
    """What SQLAlchemy raises with asyncpg: DBAPIError(.orig=adapter error <- asyncpg error)."""
    adapter_error = Exception("adapter error")
    adapter_error.__cause__ = PgError(sqlstate)
    return cls("SELECT 1", {}, adapter_error)


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(ConnectionRefusedError(), id="connection-refused"),
        pytest.param(socket.gaierror("name not known"), id="dns-failure"),
        pytest.param(TimeoutError(), id="command-timeout"),
        pytest.param(sa_exc.TimeoutError("pool exhausted"), id="pool-timeout"),
        pytest.param(sa_exc.OperationalError("SELECT 1", {}, Exception()), id="operational"),
        pytest.param(sa_exc.InterfaceError("SELECT 1", {}, Exception()), id="interface"),
        pytest.param(_wrapped("08006"), id="sqlstate-08-connection-failure"),
        pytest.param(_wrapped("53300"), id="sqlstate-53-too-many-connections"),
        pytest.param(_wrapped("57P01"), id="sqlstate-57P-admin-shutdown"),
        pytest.param(_wrapped("40P01"), id="deadlock"),
        pytest.param(_wrapped("40001"), id="serialization-failure"),
    ],
)
def test_transient_database_errors(error: Exception) -> None:
    assert is_transient_db_error(error)


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(_wrapped("23505", sa_exc.IntegrityError), id="unique-violation"),
        pytest.param(_wrapped("23514", sa_exc.IntegrityError), id="check-violation"),
        pytest.param(_wrapped("42P01", sa_exc.ProgrammingError), id="undefined-table"),
        pytest.param(ValueError("bug"), id="plain-bug"),
    ],
)
def test_non_transient_database_errors(error: Exception) -> None:
    assert not is_transient_db_error(error)


def test_connection_invalidated_flag_is_transient() -> None:
    error = sa_exc.DBAPIError("SELECT 1", {}, Exception("gone"), connection_invalidated=True)
    assert is_transient_db_error(error)


# ------------------------------------------------------------ unit of work boundary


class StubSession:
    def __init__(self, rollback_error: Exception | None = None) -> None:
        self.rollback_error = rollback_error
        self.closed = False

    async def rollback(self) -> None:
        if self.rollback_error is not None:
            raise self.rollback_error

    async def close(self) -> None:
        self.closed = True


def _uow(session: StubSession) -> SqlAlchemyUnitOfWork:
    factory: Any = lambda: session  # noqa: E731
    return SqlAlchemyUnitOfWork(factory)


async def test_unit_of_work_translates_transient_errors() -> None:
    session = StubSession()
    lost = sa_exc.OperationalError("INSERT", {}, ConnectionResetError())

    with pytest.raises(PersistenceUnavailableError) as info:
        async with _uow(session):
            raise lost

    assert info.value.__cause__ is lost  # original kept for the logs
    assert session.closed


async def test_unit_of_work_lets_other_errors_through_unchanged() -> None:
    bug = _wrapped("23514", sa_exc.IntegrityError)

    with pytest.raises(sa_exc.IntegrityError):
        async with _uow(StubSession()):
            raise bug


async def test_failing_rollback_does_not_hide_the_original_error() -> None:
    session = StubSession(rollback_error=ConnectionResetError("rollback on dead connection"))
    lost = sa_exc.OperationalError("INSERT", {}, ConnectionResetError())

    with pytest.raises(PersistenceUnavailableError) as info:
        async with _uow(session):
            raise lost

    assert info.value.__cause__ is lost
    assert session.closed


async def test_domain_level_exceptions_pass_the_boundary_untouched() -> None:
    with pytest.raises(DuplicateEventError):
        async with _uow(StubSession()):
            raise DuplicateEventError("evt_1")


# ------------------------------------------------------------ port errors


@pytest.mark.parametrize(
    "error_type", [IdempotencyStoreError, EventPublishError, PersistenceUnavailableError]
)
def test_dependency_failures_are_transient(error_type: type[Exception]) -> None:
    assert issubclass(error_type, TransientError)
    assert not issubclass(error_type, PermanentError)
