"""One contract test per read zts-live calls (``decisions/0021`` item 8; ``docs/contract.md``
*Reads*), pinning each read's shape, signs and names on the in-memory and the SQL store
alike. A change that breaks one of these breaks zts-live: it is a contract change, made in
``docs/contract.md`` and the version first.

The scenario is step 9's ladder (``decisions/0069``): arm A sells the 590/585 put spread;
arm B sells the 585/580, its 585 fill labelled *Sell to Close* by the broker. A then closes.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tt_ledger.enums import Origin
from tt_ledger.identity import AccountMapper, PassthroughResolver
from tt_ledger.ingest.broker import BrokerTransaction
from tt_ledger.rows import (
    ActivityRow,
    OpenGroupLegRow,
    OrderDetail,
    OrderInput,
    OrderLegInput,
    OrderRow,
    OrderTxnRow,
    PnlCrosscheckRow,
    PositionRow,
    TradeRow,
    TransactionDetailRow,
)
from tt_ledger.sdk import LedgerClient

T0 = datetime(2026, 12, 14, 15, 0, tzinfo=UTC)
P590 = "XSP   261214P00590000"
P585 = "XSP   261214P00585000"
P580 = "XSP   261214P00580000"


@pytest.fixture
async def ladder(ledger_store):  # noqa: ANN001
    store = ledger_store
    ledger = LedgerClient(store, accounts=AccountMapper({"main": "ACCT1"}), resolver=PassthroughResolver())
    a = await ledger.open_trade_group("main", strategy_type="vertical", underlying="XSP", bot="meic_a",
                                      initial_risk=Decimal("450"), reviewed_by="oms")
    b = await ledger.open_trade_group("main", strategy_type="vertical", underlying="XSP", bot="meic_b",
                                      reviewed_by="oms")
    for oid, group in (("A-OPEN", a), ("B-OPEN", b), ("A-CLOSE", a)):
        await ledger.record_order(OrderInput(
            account="main", tt_order_id=oid, oms_order_id=f"key-{oid}", client_order_id=f"key-{oid}",
            underlying="XSP", trade_group=group.group_id,
            legs=[OrderLegInput(symbol=P585, instrument_type="Equity Option", action="Sell to Open",
                                quantity=Decimal("1"))],
        ))

    def row(tid: str, oid: str, sid: str, action: str, cash: str, at: datetime) -> BrokerTransaction:
        value = Decimal(cash)
        return BrokerTransaction(
            id=tid, account_number="ACCT1", order_id=oid, symbol=sid, instrument_type="Equity Option",
            underlying_symbol="XSP", transaction_type="Trade", action=action, quantity=Decimal("1"),
            price=abs(value) / 100, value=abs(value), value_effect="Credit" if value > 0 else "Debit",
            net_value=abs(value), net_value_effect="Credit" if value > 0 else "Debit", executed_at=at,
        )

    await ledger.import_transactions("main", [
        row("A1", "A-OPEN", P590, "Sell to Open", "120", T0),
        row("A2", "A-OPEN", P585, "Buy to Open", "-70", T0),
        row("B1", "B-OPEN", P585, "Sell to Close", "75", T0 + timedelta(minutes=5)),
        row("B2", "B-OPEN", P580, "Buy to Open", "-40", T0 + timedelta(minutes=5)),
        row("A3", "A-CLOSE", P590, "Buy to Close", "-30", T0 + timedelta(minutes=30)),
        row("A4", "A-CLOSE", P585, "Sell to Open", "20", T0 + timedelta(minutes=30)),
    ], source_system="tastytrade")
    await ledger.rebuild_positions("main")
    pk_a = await store.get_trade_group_id(a.group_id)
    pk_b = await store.get_trade_group_id(b.group_id)
    return ledger, store, a.group_id, b.group_id, pk_a, pk_b


async def test_trade_and_trades(ladder):
    ledger, _, a, b, _, _ = ladder
    ta = await ledger.trade(a)
    assert isinstance(ta, TradeRow)
    assert (ta.origin, ta.status, ta.bot_name, ta.initial_risk) == (Origin.ZTS, "closed", "meic_a", Decimal("450"))
    assert ta.realized_pnl == Decimal("40") and ta.pnl_net == Decimal("40")
    open_rows = await ledger.trades(account="main", status="open", origin="zts")
    assert [t.group_id for t in open_rows] == [b]
    assert await ledger.trade("no-such-group") is None


async def test_signed_open_by_group_and_group_positions(ladder):
    ledger, _, _, _, pk_a, pk_b = ladder
    assert await ledger.signed_open_by_group([pk_a, pk_b, 999_999]) == {
        pk_a: {P590: 0, P585: 0},
        pk_b: {P585: -1, P580: 1},
    }
    assert await ledger.group_positions("main") == {pk_b: {P585: -1, P580: 1}}
    assert await ledger.signed_open_by_group([]) == {}


async def test_net_open_by_group_is_the_magnitude(ladder):
    ledger, _, _, _, pk_a, pk_b = ladder
    assert await ledger.net_open_by_group([pk_a, pk_b]) == {pk_a: {P590: 0, P585: 0}, pk_b: {P585: 1, P580: 1}}


async def test_open_position_shares_and_groups_on_signed_quantity(ladder):
    ledger, _, _, _, _, pk_b = ladder
    shares = await ledger.open_position_shares("main")
    assert set(shares) == {("main", P585), ("main", P580)}
    (short,) = shares[("main", P585)]
    assert isinstance(short, OpenGroupLegRow)
    assert (short.trade_group_id, short.net_open, short.direction, short.signed_net_open) == (pk_b, 1, "Short", -1)
    assert short.average_open_price == Decimal("0.75")
    assert await ledger.open_position_groups("main") == {("main", P585): pk_b, ("main", P580): pk_b}


async def test_order_transactions_for_i6_and_i8(ladder):
    ledger, _, _, b, _, _ = ladder
    rows = await ledger.order_transactions(["B-OPEN", "nothing"])
    assert set(rows) == {"B-OPEN"}
    assert all(isinstance(r, OrderTxnRow) for r in rows["B-OPEN"])
    assert [(r.tt_transaction_id, r.action, r.q, r.group_id) for r in rows["B-OPEN"]] == [
        ("B1", "Sell to Close", Decimal("-1"), b),
        ("B2", "Buy to Open", Decimal("1"), b),
    ]


async def test_group_orders_for_i9(ladder):
    ledger, _, a, _, _, _ = ladder
    orders = await ledger.group_orders(a)
    assert all(isinstance(o, OrderRow) for o in orders)
    assert sorted((o.tt_order_id, o.origin) for o in orders) == [("A-CLOSE", Origin.ZTS), ("A-OPEN", Origin.ZTS)]
    assert await ledger.group_orders("no-such-group") == []


async def test_orders_and_order_details(ladder):
    ledger, _, _, _, _, _ = ladder
    (row,) = await ledger.orders(oms_order_id="key-B-OPEN")
    assert row.tt_order_id == "B-OPEN" and row.origin is Origin.ZTS
    details = await ledger.order_details(account="main")
    assert all(isinstance(d, OrderDetail) for d in details) and len(details) == 3


async def test_trade_detail_and_account_activity(ladder):
    ledger, _, _, b, _, pk_b = ladder
    orders, activity = await ledger.trade_detail(b)
    assert [o.tt_order_id for o in orders] == ["B-OPEN"]
    assert all(isinstance(r, ActivityRow) for r in activity)
    assert sorted(r.tt_transaction_id for r in activity) == ["B1", "B2"]
    everything = await ledger.account_activity("main")
    assert {r.tt_transaction_id for r in everything} == {"A1", "A2", "A3", "A4", "B1", "B2"}
    assert {r.order_trade_group_id for r in everything if r.tt_order_id == "B-OPEN"} == {pk_b}


async def test_transactions_and_value_total(ladder):
    ledger, _, _, _, pk_a, _ = ladder
    rows, total = await ledger.transactions(account="main", trade_group_id=pk_a, limit=10)
    assert total == 4 and all(isinstance(r, TransactionDetailRow) for r in rows)
    # The paper-balance primitive sums ``value`` as stored: these rows store magnitudes.
    assert await ledger.transaction_value_total("main") == Decimal("355")


async def test_positions(ladder):
    ledger, _, _, _, _, _ = ladder
    held = {p.security_id: (p.quantity, p.quantity_direction) for p in await ledger.positions("main")}
    assert all(isinstance(p, PositionRow) for p in await ledger.positions("main"))
    assert held == {P585: (Decimal("1"), "Short"), P580: (Decimal("1"), "Long")}


async def test_pnl_crosscheck_lists_and_never_raises(ladder):
    ledger, _, a, _, _, _ = ladder
    rows = await ledger.pnl_crosscheck("main")
    assert all(isinstance(r, PnlCrosscheckRow) for r in rows)
    # A closed group with no closed_positions rows joined to it is listed for the operator.
    assert [(r.group_id, r.cash_pnl_net, r.reasons) for r in rows] == [(a, Decimal("40"), ["no_closed_positions"])]
