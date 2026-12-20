from __future__ import annotations

import dataclasses
from typing import Any

import pytest

from domain.errors import CurrencyMismatchError, InvalidMoneyError
from domain.money import Money


def test_valid_money() -> None:
    m = Money(1999, "USD")
    assert m.amount_minor == 1999
    assert m.currency == "USD"


def test_equality_is_by_value() -> None:
    assert Money(100, "EUR") == Money(100, "EUR")
    assert Money(100, "EUR") != Money(100, "USD")
    assert hash(Money(100, "EUR")) == hash(Money(100, "EUR"))


def test_is_immutable() -> None:
    m = Money(100, "USD")
    with pytest.raises(dataclasses.FrozenInstanceError):
        m.amount_minor = 5  # type: ignore[misc]


@pytest.mark.parametrize("amount", [-1, 1.5, "100", True, None])
def test_rejects_invalid_amount(amount: Any) -> None:
    with pytest.raises(InvalidMoneyError):
        Money(amount, "USD")


@pytest.mark.parametrize("currency", ["usd", "US", "USDX", "", "U$D", None])
def test_rejects_invalid_currency(currency: Any) -> None:
    with pytest.raises(InvalidMoneyError):
        Money(100, currency)


def test_zero() -> None:
    assert Money.zero("GBP") == Money(0, "GBP")


def test_add_and_subtract_same_currency() -> None:
    assert Money(100, "USD") + Money(50, "USD") == Money(150, "USD")
    assert Money(100, "USD") - Money(40, "USD") == Money(60, "USD")


def test_subtract_cannot_go_negative() -> None:
    with pytest.raises(InvalidMoneyError):
        Money(10, "USD") - Money(11, "USD")


def test_arithmetic_rejects_currency_mismatch() -> None:
    with pytest.raises(CurrencyMismatchError):
        Money(100, "USD") + Money(100, "EUR")
    with pytest.raises(CurrencyMismatchError):
        _ = Money(100, "USD") < Money(100, "EUR")


def test_comparisons() -> None:
    assert Money(1, "USD") < Money(2, "USD")
    assert Money(2, "USD") >= Money(2, "USD")
