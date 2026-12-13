"""Доменные правила биллинга: деньги, дневная ставка, кошелёк тенанта."""

from dataclasses import dataclass
from decimal import Decimal

CENT = Decimal("0.01")
BONUS_THRESHOLD = Decimal("10000")
BONUS_RATE = Decimal("0.1")


@dataclass(frozen=True, order=True)
class Money:
    amount: Decimal

    @classmethod
    def of(cls, value: Decimal | int | float | str) -> "Money":
        return cls(Decimal(str(value)))

    def __add__(self, other: "Money") -> "Money":
        return Money(self.amount + other.amount)

    def __sub__(self, other: "Money") -> "Money":
        return Money(self.amount - other.amount)


def tariff_daily_amount(price: Decimal | float, period_days: int) -> Money:
    daily = Decimal(str(price)) / Decimal(str(period_days))
    return Money(daily.quantize(CENT))


@dataclass(frozen=True)
class Wallet:
    main: Money
    bonus: Money

    @classmethod
    def from_balance(cls, balance) -> "Wallet":
        return cls(Money.of(balance.main_balance), Money.of(balance.bonus_balance))

    @property
    def total(self) -> Money:
        return self.main + self.bonus

    def can_pay(self, amount: Money) -> bool:
        return self.main >= amount

    def days_left(self, daily_cost: Money) -> int:
        return int(self.total.amount / daily_cost.amount)

    def adjust(self, amount: Money, balance_type: str) -> "Wallet":
        if balance_type == "main":
            return Wallet(self.main + amount, self.bonus)
        if balance_type == "bonus":
            return Wallet(self.main, self.bonus + amount)
        return self

    def adjust_with_bonus(self, amount: Money, balance_type: str) -> "Wallet":
        wallet = self.adjust(amount, balance_type)
        if balance_type == "main" and amount.amount >= BONUS_THRESHOLD:
            wallet = wallet.adjust(Money(amount.amount * BONUS_RATE), "bonus")
        return wallet