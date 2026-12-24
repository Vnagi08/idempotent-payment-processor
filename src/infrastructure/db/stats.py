"""SqlTableCounts: the TableCounter port. Three COUNT(*)s in ONE statement.

One statement = one snapshot: the three numbers are consistent with each other even
while the worker is committing (an event's order and processed_events row appear
together or not at all, so the counts never show one without the other).
"""

from __future__ import annotations

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql.expression import ScalarSelect

from application.ports import StatsUnavailableError, TableCounts
from infrastructure.db.models import Base, OrderRow, ProcessedEventRow, RefundRow
from infrastructure.db.session import SessionFactory


def _count(model: type[Base]) -> ScalarSelect[int]:
    return select(func.count()).select_from(model).scalar_subquery()


class SqlTableCounts:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._sessions = session_factory

    async def counts(self) -> TableCounts:
        statement = select(_count(OrderRow), _count(RefundRow), _count(ProcessedEventRow))
        try:
            async with self._sessions() as session:
                orders, refunds, processed = (await session.execute(statement)).one()
        except (SQLAlchemyError, OSError) as exc:
            raise StatsUnavailableError(f"database: {exc!r}") from exc
        return TableCounts(orders=orders, refunds=refunds, processed_events=processed)
