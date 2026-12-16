"""q(t) and the walk (zts-lab ``ORDERS.md`` §5.5, defined 2026-12-16 for ``v0.2.0``)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from tt_ledger.rows import TxnRow
from tt_ledger.signed import q_by_transaction, signed_open, signed_open_by_group, walk

T0 = datetime(2026, 12, 14, 15, 0, tzinfo=UTC)
S = "XSP   261214P00585000"


def _t(tid: str, action: str | None, qty: str, *, at: datetime = T0, sub: str | None = None,
       kind: str = "Trade", group: int | None = None, sid: str = S) -> TxnRow:
    return TxnRow(
        tt_transaction_id=tid, tt_order_id=None, account="main", transaction_type=kind,
        transaction_sub_type=sub, action=action, security_id=sid, quantity=Decimal(qty),
        executed_at=at, trade_group_id=group,
    )


def test_a_trade_row_is_signed_by_its_action_never_its_effect():
    rows = [_t("1", "Sell to Close", "1"), _t("2", "Buy to Open", "2", at=T0 + timedelta(seconds=1))]
    assert q_by_transaction(rows) == {"1": Decimal("-1"), "2": Decimal("2")}
    assert signed_open(rows) == {S: Decimal("1")}


def test_bare_futures_actions_and_deliveries_are_signed_too():
    rows = [
        _t("1", "Buy", "1"),
        _t("2", "Sell to Open", "1", kind="Receive Deliver", at=T0 + timedelta(seconds=1)),
    ]
    assert q_by_transaction(rows) == {"1": Decimal("1"), "2": Decimal("-1")}


def test_a_removal_with_a_closing_action_takes_the_actions_sign():
    rows = [
        _t("1", "Buy to Open", "1"),
        _t("2", "Sell to Close", "1", kind="Receive Deliver", sub="Expiration", at=T0 + timedelta(hours=1)),
    ]
    assert signed_open(rows) == {S: Decimal("0")}


def test_a_removal_with_no_action_is_signed_against_the_holding():
    short = [_t("1", "Sell to Open", "2"), _t("2", None, "2", kind="Receive Deliver", sub="Expiration",
                                              at=T0 + timedelta(hours=1))]
    assert q_by_transaction(short)["2"] == Decimal("2")
    long_ = [_t("1", "Buy to Open", "1"), _t("2", None, "1", kind="Receive Deliver", sub="Expiration",
                                             at=T0 + timedelta(hours=1))]
    assert q_by_transaction(long_)["2"] == Decimal("-1")


def test_a_removal_against_a_flat_holding_counts_zero():
    assert q_by_transaction([_t("1", None, "1", kind="Receive Deliver", sub="Expiration")]) == {"1": Decimal("0")}


def test_a_cash_settled_pair_counts_once():
    """The removal row is the contract count; its cash partner at the same instant counts 0.
    Alone, the cash row is the removal."""
    at = T0 + timedelta(hours=14)
    pair = [
        _t("1", "Sell to Open", "1"),
        _t("2", "Buy to Close", "1", kind="Receive Deliver", sub="Assignment", at=at),
        _t("3", "Buy to Close", "1", kind="Receive Deliver", sub="Cash Settled Assignment", at=at),
    ]
    assert q_by_transaction(pair) == {"1": Decimal("-1"), "2": Decimal("1"), "3": Decimal("0")}
    alone = [pair[0], pair[2]]
    assert signed_open(alone) == {S: Decimal("0")}


def test_money_movement_counts_zero():
    assert q_by_transaction([_t("1", "Buy", "1", kind="Money Movement", sub="Mark to Market")]) == {"1": Decimal("0")}


def test_the_walk_is_by_executed_at_then_transaction_id():
    rows = [_t("b", "Buy to Open", "1"), _t("a", "Sell to Open", "1"), _t("c", "Buy", "1", at=T0 - timedelta(1))]
    assert [s.row.tt_transaction_id for s in walk(rows)[S]] == ["c", "a", "b"]


def test_a_step_splits_at_zero_in_quantity():
    rows = [_t("1", "Buy to Open", "1"), _t("2", "Sell to Close", "3", at=T0 + timedelta(seconds=1))]
    step = walk(rows)[S][1]
    assert (step.before, step.q, step.closing, step.opening) == (1, -3, 1, 2)


def test_each_group_is_walked_over_its_own_rows():
    rows = [_t("1", "Buy to Open", "1", group=1), _t("2", "Sell to Close", "1", group=2),
            _t("3", "Sell to Open", "1", group=None)]
    assert signed_open_by_group(rows) == {1: {S: Decimal("1")}, 2: {S: Decimal("-1")}}
