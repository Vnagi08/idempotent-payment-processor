"""Domain entities. Pure Python: standard library + domain only."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum

from domain.errors import (
    CurrencyMismatchError,
    InvalidOrderStateError,
    RefundExceedsPaidAmountError,
)
from domain.money import Money


class EventType(StrEnum):
    PAYMENT_SUCCEEDED = "payment.succeeded"
    REFUND_CREATED = "refund.created"


@dataclass(frozen=True, slots=True)
class PaymentEvent:
    """An immutable fact reported by the payment provider.

    `event_id` is the provider's unique ID for the event; it is the key that
    idempotency will be built on (the same event_id must take effect only once).
    """

    event_id: str
    type: EventType
    amount: Money
    order_ref: str
    created_at: datetime

    def __post_init__(self) -> None:
        if not self.event_id:
            raise ValueError("event_id must be non-empty")
        if not self.order_ref:
            raise ValueError("order_ref must be non-empty")
        if self.created_at.tzinfo is None:
            raise ValueError("created_at must be timezone-aware")


class OrderStatus(StrEnum):
    PENDING = "pending"
    PAID = "paid"
    PARTIALLY_REFUNDED = "partially_refunded"
    REFUNDED = "refunded"


@dataclass(frozen=True, slots=True)
class Refund:
    refund_id: str
    order_ref: str
    amount: Money
    created_at: datetime


@dataclass(slots=True)
class Order:
    """An order whose lifecycle is driven by payment events."""

    order_ref: str
    total: Money
    status: OrderStatus = OrderStatus.PENDING
    refunded: Money = field(init=False)

    def __post_init__(self) -> None:
        self.refunded = Money.zero(self.total.currency)

    @classmethod
    def restore(cls, order_ref: str, total: Money, status: OrderStatus, refunded: Money) -> Order:
        """Rebuild an existing order from storage (constructor is for NEW orders)."""
        if refunded.currency != total.currency:
            raise CurrencyMismatchError(f"{refunded.currency} vs {total.currency}")
        if refunded > total:
            raise RefundExceedsPaidAmountError(f"order {order_ref}: refunded {refunded} > {total}")
        order = cls(order_ref=order_ref, total=total, status=status)
        order.refunded = refunded
        return order

    def mark_paid(self, amount: Money) -> None:
        if self.status is not OrderStatus.PENDING:
            raise InvalidOrderStateError(
                f"order {self.order_ref} cannot be paid from status {self.status}"
            )
        if amount != self.total:
            raise InvalidOrderStateError(
                f"order {self.order_ref}: paid {amount}, expected {self.total}"
            )
        self.status = OrderStatus.PAID

    def apply_refund(self, refund: Refund) -> None:
        if refund.order_ref != self.order_ref:
            raise InvalidOrderStateError("refund belongs to a different order")
        if self.status not in (OrderStatus.PAID, OrderStatus.PARTIALLY_REFUNDED):
            raise InvalidOrderStateError(
                f"order {self.order_ref} cannot be refunded from status {self.status}"
            )
        if refund.amount.currency != self.total.currency:
            raise CurrencyMismatchError(f"{refund.amount.currency} vs {self.total.currency}")
        new_refunded = self.refunded + refund.amount
        if new_refunded > self.total:
            raise RefundExceedsPaidAmountError(
                f"order {self.order_ref}: refunding {new_refunded} of {self.total}"
            )
        self.refunded = new_refunded
        self.status = (
            OrderStatus.REFUNDED if new_refunded == self.total else OrderStatus.PARTIALLY_REFUNDED
        )
