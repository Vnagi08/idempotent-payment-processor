"""Money value object."""

from __future__ import annotations

import re
from dataclasses import dataclass

from domain.errors import CurrencyMismatchError, InvalidMoneyError

_CURRENCY_RE = re.compile(r"^[A-Z]{3}$")


@dataclass(frozen=True, slots=True)
class Money:
    """A non-negative amount in a currency's minor unit (e.g. cents).

    Integers, never floats: 0.1 + 0.2 != 0.3 in binary floating point, which is
    unacceptable for money. 1999 with currency "USD" means $19.99.
    """

    amount_minor: int
    currency: str

    def __post_init__(self) -> None:
        # bool is a subclass of int in Python, so reject it explicitly.
        if not isinstance(self.amount_minor, int) or isinstance(self.amount_minor, bool):
            raise InvalidMoneyError(f"amount_minor must be int, got {type(self.amount_minor)}")
        if self.amount_minor < 0:
            raise InvalidMoneyError(f"amount_minor must be >= 0, got {self.amount_minor}")
        if not isinstance(self.currency, str) or not _CURRENCY_RE.fullmatch(self.currency):
            raise InvalidMoneyError(f"currency must be a 3-letter ISO code, got {self.currency!r}")

    @classmethod
    def zero(cls, currency: str) -> Money:
        return cls(0, currency)

    def _check_same_currency(self, other: Money) -> None:
        if self.currency != other.currency:
            raise CurrencyMismatchError(f"{self.currency} vs {other.currency}")

    def __add__(self, other: Money) -> Money:
        self._check_same_currency(other)
        return Money(self.amount_minor + other.amount_minor, self.currency)

    def __sub__(self, other: Money) -> Money:
        """Subtract; raises InvalidMoneyError if the result would be negative."""
        self._check_same_currency(other)
        return Money(self.amount_minor - other.amount_minor, self.currency)

    def __lt__(self, other: Money) -> bool:
        self._check_same_currency(other)
        return self.amount_minor < other.amount_minor

    def __le__(self, other: Money) -> bool:
        self._check_same_currency(other)
        return self.amount_minor <= other.amount_minor

    def __gt__(self, other: Money) -> bool:
        self._check_same_currency(other)
        return self.amount_minor > other.amount_minor

    def __ge__(self, other: Money) -> bool:
        self._check_same_currency(other)
        return self.amount_minor >= other.amount_minor

    def __str__(self) -> str:
        return f"{self.amount_minor} {self.currency} (minor units)"
