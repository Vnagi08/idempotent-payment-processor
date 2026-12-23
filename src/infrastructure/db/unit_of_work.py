"""SqlAlchemyUnitOfWork: one AsyncSession = one transaction shared by all repositories."""

from __future__ import annotations

from types import TracebackType
from typing import Self

from sqlalchemy.ext.asyncio import AsyncSession

from infrastructure.db.repositories import (
    SqlOrderRepository,
    SqlProcessedEventRepository,
    SqlRefundRepository,
)
from infrastructure.db.session import SessionFactory


class SqlAlchemyUnitOfWork:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory
        self._session: AsyncSession | None = None
        self._orders: SqlOrderRepository | None = None
        self._refunds: SqlRefundRepository | None = None
        self._processed_events: SqlProcessedEventRepository | None = None

    async def __aenter__(self) -> Self:
        session = self._session_factory()
        self._session = session
        self._orders = SqlOrderRepository(session)
        self._refunds = SqlRefundRepository(session)
        self._processed_events = SqlProcessedEventRepository(session)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        session = self._require_session()
        try:
            # No-op after a successful commit; otherwise discards everything.
            await session.rollback()
        finally:
            await session.close()
            self._session = None

    async def commit(self) -> None:
        await self._require_session().commit()

    async def rollback(self) -> None:
        await self._require_session().rollback()

    @property
    def orders(self) -> SqlOrderRepository:
        if self._orders is None:
            raise RuntimeError("unit of work not entered")
        return self._orders

    @property
    def refunds(self) -> SqlRefundRepository:
        if self._refunds is None:
            raise RuntimeError("unit of work not entered")
        return self._refunds

    @property
    def processed_events(self) -> SqlProcessedEventRepository:
        if self._processed_events is None:
            raise RuntimeError("unit of work not entered")
        return self._processed_events

    def _require_session(self) -> AsyncSession:
        if self._session is None:
            raise RuntimeError("unit of work not entered")
        return self._session
