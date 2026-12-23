"""Domain errors. Raised when a business rule would be violated."""


class DomainError(Exception):
    """Base class for every business-rule violation."""


class InvalidMoneyError(DomainError):
    """Amount or currency is not a valid Money value."""


class CurrencyMismatchError(DomainError):
    """Arithmetic attempted between Money values of different currencies."""


class InvalidOrderStateError(DomainError):
    """The requested transition is not allowed from the order's current status."""


class RefundExceedsPaidAmountError(DomainError):
    """A refund would make the total refunded larger than what was paid."""


class UnknownOrderError(DomainError):
    """An event refers to an order that does not exist."""
