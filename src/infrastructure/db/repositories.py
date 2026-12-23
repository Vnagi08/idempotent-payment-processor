"""SQLAlchemy implementations of the persistence ports."""

from __future__ import annotations

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from application.ports import DuplicateEventError
from domain.entities import Order, OrderStatus, PaymentEvent, Refund
from domain.money import Money
from infrastructure.db.models import (
    PROCESSED_EVENTS_UNIQUE,
    OrderRow,
    ProcessedEventRow,
    RefundRow,
)


def violated_constraint(exc: IntegrityError) -> str | None:
    """Name of the constraint Postgres reported, if any.

    With asyncpg, SQLAlchemy's `exc.orig` wraps the driver's exception
    (e.g. asyncpg.UniqueViolationError), which carries `constraint_name`.
    """
    for candidate in (exc.orig, getattr(exc.orig, "__cause__", None)):
        name = getattr(candidate, "constraint_name", None)
        if isinstance(name, str):
            return name
    return None


class SqlOrderRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, order_ref: str) -> Order | None:
        # FOR UPDATE: lock the row until commit, so two concurrent refunds for the
        # same order are applied one after the other (no lost update of refunded).
        row = await self._session.get(OrderRow, order_ref, with_for_update=True)
        if row is None:
            return None
        return Order.restore(
            order_ref=row.order_ref,
            total=Money(row.total_minor, row.currency),
            status=OrderStatus(row.status),
            refunded=Money(row.refunded_minor, row.currency),
        )

    async def add(self, order: Order) -> None:
        self._session.add(
            OrderRow(
                order_ref=order.order_ref,
                total_minor=order.total.amount_minor,
                currency=order.total.currency,
                status=order.status.value,
                refunded_minor=order.refunded.amount_minor,
            )
        )
        await self._session.flush()

    async def update(self, order: Order) -> None:
        row = await self._session.get(OrderRow, order.order_ref)
        if row is None:
            raise LookupError(f"order {order.order_ref} not found for update")
        row.status = order.status.value
        row.refunded_minor = order.refunded.amount_minor
        await self._session.flush()


class SqlRefundRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, refund: Refund) -> None:
        self._session.add(
            RefundRow(
                refund_id=refund.refund_id,
                order_ref=refund.order_ref,
                amount_minor=refund.amount.amount_minor,
                currency=refund.amount.currency,
                created_at=refund.created_at,
            )
        )
        await self._session.flush()


class SqlProcessedEventRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, event: PaymentEvent) -> None:
        self._session.add(ProcessedEventRow(event_id=event.event_id, event_type=event.type.value))
        try:
            # Flush now so a duplicate is detected here, before any business write.
            # If another transaction inserted the same event_id and hasn't committed
            # yet, Postgres makes this INSERT wait for it, then fails it.
            await self._session.flush()
        except IntegrityError as exc:
            if violated_constraint(exc) == PROCESSED_EVENTS_UNIQUE:
                raise DuplicateEventError(event.event_id) from exc
            raise
