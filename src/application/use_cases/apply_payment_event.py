"""The business effect of a payment event, expressed through the unit of work.

Does NOT commit and does NOT record the event as processed — the caller
(ProcessPaymentEvent) does both, so the effect and the processed_events row are
written in the same transaction.
"""

from __future__ import annotations

from application.ports import UnitOfWork
from domain.entities import EventType, Order, PaymentEvent, Refund
from domain.errors import UnknownOrderError


async def apply_payment_event(uow: UnitOfWork, event: PaymentEvent) -> None:
    """Raises a DomainError if the event breaks a business rule."""
    match event.type:
        case EventType.PAYMENT_SUCCEEDED:
            await _payment_succeeded(uow, event)
        case EventType.REFUND_CREATED:
            await _refund_created(uow, event)


async def _payment_succeeded(uow: UnitOfWork, event: PaymentEvent) -> None:
    existing = await uow.orders.get(event.order_ref)
    if existing is not None:
        # A DIFFERENT event (different event_id) paying the same order again:
        # the domain rejects paying a non-pending order.
        existing.mark_paid(event.amount)
        return  # unreachable: mark_paid raises InvalidOrderStateError
    order = Order(order_ref=event.order_ref, total=event.amount)
    order.mark_paid(event.amount)
    await uow.orders.add(order)


async def _refund_created(uow: UnitOfWork, event: PaymentEvent) -> None:
    order = await uow.orders.get(event.order_ref)
    if order is None:
        raise UnknownOrderError(f"refund {event.event_id} for unknown order {event.order_ref}")
    # The payload carries no separate refund id; the refund event's id identifies it.
    refund = Refund(
        refund_id=event.event_id,
        order_ref=event.order_ref,
        amount=event.amount,
        created_at=event.created_at,
    )
    order.apply_refund(refund)  # enforces: paid status, same currency, not over-refunded
    await uow.refunds.add(refund)
    await uow.orders.update(order)
