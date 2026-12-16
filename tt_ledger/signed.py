"""Signed quantity — q(t), the walk, and each group's Σ q(t) (zts-lab ``ORDERS.md`` §5.5, §5.6).

The one implementation every signed read, the intent path's open-or-close rule
(``decisions/0069``) and the invariant checks share, so no two of them can disagree.

**q(t)** for a transaction *t*:

* a ``Trade`` row's ``quantity`` signed by its action, ``+`` for a buy and ``-`` for a sell;
  so is a ``Receive Deliver`` row with a trade-like action that removes nothing (a delivery
  into a future or shares);
* a **removal row** — sub-type ``Expiration``, ``Assignment``, ``Exercise``, ``Cash Settled
  Assignment`` or ``Cash Settled Exercise`` — moves the holding toward zero by its
  ``quantity``'s magnitude, once per security and event: the cash partner of a cash-settled
  assignment or exercise counts 0 when a removal row of the same security and instant exists,
  and alone it is the removal. A closing action, where the broker stamps one, gives its sign;
  a removal with no action is signed against the holding at its point in the walk (0 when the
  holding is flat — there is nothing to remove);
* a ``Money Movement`` row, and any row with neither a trade-like action nor a removal
  sub-type, counts 0.

**The walk** takes one security's transactions by ``executed_at``, then
``tt_transaction_id`` (a row with no ``executed_at`` last). Only a removal row with no
action depends on the walk; every other q(t) is a property of its row alone.

Rows are duck-typed: anything with ``security_id``, ``transaction_type``,
``transaction_sub_type``, ``action``, ``quantity``, ``executed_at`` and ``tt_transaction_id``
(``TxnRow``, ``ActivityRow``).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

REMOVAL_SUB_TYPES: frozenset[str] = frozenset(
    {
        "Expiration",
        "Assignment",
        "Exercise",
        "Cash Settled Assignment",
        "Cash Settled Exercise",
    }
)
CASH_PARTNER_SUB_TYPES: frozenset[str] = frozenset({"Cash Settled Assignment", "Cash Settled Exercise"})

_ZERO = Decimal("0")


def action_sign(action: str | None) -> int | None:
    """``+1`` for a buy, ``-1`` for a sell, ``None`` for no trade-like action."""
    verb = (action or "").strip().lower()
    if verb.startswith("buy"):
        return 1
    if verb.startswith("sell"):
        return -1
    return None


def is_removal(row: Any) -> bool:
    return (getattr(row, "transaction_sub_type", None) or "").strip() in REMOVAL_SUB_TYPES


def walk_key(row: Any) -> tuple:
    at = getattr(row, "executed_at", None)
    return (at is None, at or datetime.min, getattr(row, "tt_transaction_id", None) or "")


@dataclass(frozen=True)
class Step:
    """One row's place in its security's walk: the holding before it, its q(t), and how much
    of |q(t)| moved the holding toward zero (``closing``) and away from it (``opening``)."""

    row: Any
    before: Decimal
    q: Decimal

    @property
    def after(self) -> Decimal:
        return self.before + self.q

    @property
    def closing(self) -> Decimal:
        if self.q == 0 or self.before == 0 or (self.before > 0) == (self.q > 0):
            return _ZERO
        return min(abs(self.q), abs(self.before))

    @property
    def opening(self) -> Decimal:
        return abs(self.q) - self.closing


def _cash_partner_instants(rows: list) -> set:
    """(security_id, executed_at) of every non-cash removal row: a cash partner at one of
    these instants is the money half of an event already counted."""
    return {
        (r.security_id, r.executed_at)
        for r in rows
        if is_removal(r) and (r.transaction_sub_type or "").strip() not in CASH_PARTNER_SUB_TYPES
    }


def _q(row: Any, holding: Decimal, partners: set) -> Decimal:
    if (getattr(row, "transaction_type", None) or "") == "Money Movement":
        return _ZERO
    qty = getattr(row, "quantity", None)
    if qty is None:
        return _ZERO
    magnitude = abs(Decimal(qty))
    if is_removal(row):
        sub_type = (row.transaction_sub_type or "").strip()
        if sub_type in CASH_PARTNER_SUB_TYPES and (row.security_id, row.executed_at) in partners:
            return _ZERO
        sign = action_sign(row.action)
        if sign is None:
            if holding == 0:
                return _ZERO
            sign = -1 if holding > 0 else 1
        return sign * magnitude
    sign = action_sign(getattr(row, "action", None))
    return _ZERO if sign is None else sign * magnitude


def walk(rows: Iterable[Any]) -> dict[str, list[Step]]:
    """Every row with a ``security_id``, walked per security in §5.5's order."""
    by_security: dict[str, list] = {}
    for row in rows:
        sid = getattr(row, "security_id", None)
        if sid is not None:
            by_security.setdefault(sid, []).append(row)
    out: dict[str, list[Step]] = {}
    for sid, sec_rows in by_security.items():
        sec_rows.sort(key=walk_key)
        partners = _cash_partner_instants(sec_rows)
        holding = _ZERO
        steps: list[Step] = []
        for row in sec_rows:
            q = _q(row, holding, partners)
            steps.append(Step(row=row, before=holding, q=q))
            holding += q
        out[sid] = steps
    return out


def signed_open(rows: Iterable[Any]) -> dict[str, Decimal]:
    """Σ q(t) per security over ``rows`` (one scope: one group, or one account), every
    security the rows touch included, zero or not."""
    return {
        sid: (steps[-1].after if steps else _ZERO) for sid, steps in walk(rows).items()
    }


def q_by_transaction(rows: Iterable[Any]) -> dict[str, Decimal]:
    """q(t) per ``tt_transaction_id``, each walked in its own security's scope."""
    return {
        step.row.tt_transaction_id: step.q
        for steps in walk(rows).values()
        for step in steps
    }


def signed_open_by_group(rows: Iterable[Any]) -> dict[int, dict[str, Decimal]]:
    """``trade_group_id -> {security_id: Σ q(t)}``, each group walked over its own rows only
    (``open(g, s)``); rows with no group are skipped."""
    by_group: dict[int, list] = {}
    for row in rows:
        pk = getattr(row, "trade_group_id", None)
        if pk is not None:
            by_group.setdefault(pk, []).append(row)
    return {pk: signed_open(group_rows) for pk, group_rows in by_group.items()}


def signed_value(row: Any) -> Decimal:
    """v(t): ``value`` signed by ``value_effect`` (``Credit`` +, ``Debit`` −). A row with no
    effect (a paper fill, §9) carries its value already signed."""
    value = Decimal(getattr(row, "value", None) or 0)
    effect = getattr(row, "value_effect", None)
    if effect == "Debit":
        return -abs(value)
    if effect == "Credit":
        return abs(value)
    if effect == "None":
        return _ZERO
    return value


def signed_net(row: Any) -> Decimal:
    """n(t): ``net_value`` signed by ``net_value_effect``, the same rule as ``signed_value``."""
    value = Decimal(getattr(row, "net_value", None) or 0)
    effect = getattr(row, "net_value_effect", None)
    if effect == "Debit":
        return -abs(value)
    if effect == "Credit":
        return abs(value)
    if effect == "None":
        return _ZERO
    return value


def fees(row: Any) -> Decimal:
    """f(t): the four fee columns summed as magnitudes."""
    return sum(
        (
            abs(Decimal(getattr(row, name, None) or 0))
            for name in ("commission", "clearing_fees", "regulatory_fees", "proprietary_index_option_fees")
        ),
        _ZERO,
    )


def open_position_groups(rows: Iterable[Any]) -> list[tuple[str, str, int]]:
    """``(account, security_id, group pk)`` while that group's Σ q(t) on the security is not
    zero (``LedgerClient.open_position_groups``)."""
    rows = list(rows)
    accounts = {r.trade_group_id: r.account for r in rows if getattr(r, "trade_group_id", None) is not None}
    return sorted(
        (accounts[pk], sid, pk)
        for pk, nets in signed_open_by_group(rows).items()
        for sid, net in nets.items()
        if net != 0
    )


def net_open_magnitudes(rows: Iterable[Any]) -> dict[int, dict[str, int]]:
    """``trade_group_id -> {security_id: |Σ q(t)|}`` (``net_open_by_group``'s magnitude form)."""
    return {
        pk: {sid: int(abs(net)) for sid, net in nets.items()}
        for pk, nets in signed_open_by_group(rows).items()
    }


__all__ = [
    "fees",
    "signed_net",
    "signed_value",
    "net_open_magnitudes",
    "open_position_groups",
    "CASH_PARTNER_SUB_TYPES",
    "REMOVAL_SUB_TYPES",
    "Step",
    "action_sign",
    "is_removal",
    "q_by_transaction",
    "signed_open",
    "signed_open_by_group",
    "walk",
    "walk_key",
]
