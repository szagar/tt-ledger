"""``decisions/0069``: within a group, a registered fill opens or closes by that group's own
signed net for the security, never by its action (zts-lab ``ORDERS.md`` §5.6).

Step 9's case (zts-live #27, 2026-12-13): arm A sells the 590/585 put spread, so the account
holds the 585 put long; arm B then sells the 585/580 put spread, and the broker labels B's
585 fill *Sell to Close*. ``v0.1.0`` sent that fill to exit handling against group B, where
nothing was held: B read the 580 leg alone and the 585 leg was in no group. Each group's
quantity, premium and realized P&L must equal its own fills' signed sums.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tt_ledger.enums import TradeGroupEventType, TradeGroupStatus
from tt_ledger.identity import AccountMapper, PassthroughResolver
from tt_ledger.ingest.broker import BrokerTransaction, PlacedFill, PlacedLeg, PlacedOrder
from tt_ledger.ingest.mock_broker import MockTastyTradeClient
from tt_ledger.ingest.pull import sync_orders, sync_transactions
from tt_ledger.ingest.reconcile import reconcile
from tt_ledger.rows import OrderInput
from tt_ledger.sdk import LedgerClient

T0 = datetime(2026, 12, 14, 15, 0, tzinfo=UTC)
P590 = "XSP   261214P00590000"
P585 = "XSP   261214P00585000"
P580 = "XSP   261214P00580000"


@pytest.fixture
def accounts() -> AccountMapper:
    return AccountMapper({"main": "ACCT1"})


@pytest.fixture
def store(ledger_store):  # noqa: ANN001
    return ledger_store


@pytest.fixture
def ledger(store, accounts) -> LedgerClient:
    return LedgerClient(store, accounts=accounts, resolver=PassthroughResolver())


def _order(broker: MockTastyTradeClient, order_id: str, at: datetime, legs: list[tuple[str, str, str]]) -> None:
    """A filled multi-leg order and one ``Trade`` transaction per leg. ``legs`` holds
    ``(symbol, the broker's action, signed cash)``: the value a credit +, a debit −."""
    broker.add_order(
        PlacedOrder(
            id=order_id, account_number="ACCT1", received_at=at, underlying_symbol="XSP",
            status="Filled", terminal_at=at,
            legs=[
                PlacedLeg(
                    instrument_type="Equity Option", symbol=sym, action=action,
                    quantity=Decimal("1"), remaining_quantity=Decimal("0"),
                    fills=[PlacedFill(fill_id=f"{order_id}-{i}", quantity=Decimal("1"),
                                      fill_price=abs(Decimal(cash)) / 100, filled_at=at)],
                )
                for i, (sym, action, cash) in enumerate(legs)
            ],
        )
    )
    for i, (sym, action, cash) in enumerate(legs):
        value = Decimal(cash)
        broker.add_transaction(
            BrokerTransaction(
                id=f"TXN-{order_id}-{i}", account_number="ACCT1", order_id=order_id,
                underlying_symbol="XSP", symbol=sym, instrument_type="Equity Option",
                transaction_type="Trade", transaction_sub_type=action, action=action,
                quantity=Decimal("1"), price=abs(value) / 100,
                value=abs(value), value_effect="Credit" if value >= 0 else "Debit",
                net_value=abs(value), net_value_effect="Credit" if value >= 0 else "Debit",
                executed_at=at, transaction_date=at.date(),
            )
        )


async def _registered(ledger: LedgerClient, *orders: str) -> str:
    trade = await ledger.open_trade_group("main", strategy_type="vertical", underlying="XSP", reviewed_by="oms")
    for order_id in orders:
        await ledger.record_order(OrderInput(account="main", tt_order_id=order_id, trade_group=trade.group_id))
    return trade.group_id


async def _sync(store, accounts, broker) -> None:  # noqa: ANN001
    resolver = PassthroughResolver()
    await sync_orders(store, "main", client=broker, accounts=accounts, resolver=resolver)
    await sync_transactions(store, "main", client=broker, accounts=accounts, resolver=resolver)
    await reconcile(store, "main")


async def _signed(ledger: LedgerClient, store, group_id: str) -> dict[str, int]:  # noqa: ANN001
    pk = await store.get_trade_group_id(group_id)
    return (await ledger.signed_open_by_group([pk])).get(pk, {})


async def test_step_9s_case_each_group_holds_its_own_legs(ledger, store, accounts):
    a = await _registered(ledger, "A-OPEN")
    b = await _registered(ledger, "B-OPEN")
    broker = MockTastyTradeClient()
    # A: sell 590, buy 585 — a credit spread; the account now holds the 585 long.
    _order(broker, "A-OPEN", T0, [(P590, "Sell to Open", "120"), (P585, "Buy to Open", "-70")])
    # B: sell 585 (labelled TO CLOSE at the broker, against A's long), buy 580.
    _order(broker, "B-OPEN", T0 + timedelta(minutes=5), [(P585, "Sell to Close", "75"), (P580, "Buy to Open", "-40")])
    await _sync(store, accounts, broker)

    assert await _signed(ledger, store, a) == {P590: -1, P585: 1}
    assert await _signed(ledger, store, b) == {P585: -1, P580: 1}, "B's 585 opens a short in B"

    tb = await ledger.trade(b)
    assert tb.status == TradeGroupStatus.OPEN.value
    assert tb.quantity == Decimal("1")
    assert tb.total_premium == Decimal("35"), "B's premium is its own two fills: +75 − 40"
    assert tb.leg_count == 2
    ta = await ledger.trade(a)
    assert ta.total_premium == Decimal("50")

    # No exit was recorded against B for a fill that opened in it.
    pk_b = await store.get_trade_group_id(b)
    events = [e.event_type for e in await store.get_trade_group_events([pk_b])]
    assert TradeGroupEventType.PARTIAL_EXIT.value not in events

    # The account's legs: the 585 nets to 0 across the two groups, as the broker holds it.
    groups = await ledger.group_positions("main")
    assert sum(nets.get(P585, 0) for nets in groups.values()) == 0


async def test_closing_both_groups_by_their_own_nets_realizes_each_groups_cash(ledger, store, accounts):
    a = await _registered(ledger, "A-OPEN", "A-CLOSE")
    b = await _registered(ledger, "B-OPEN", "B-CLOSE")
    broker = MockTastyTradeClient()
    _order(broker, "A-OPEN", T0, [(P590, "Sell to Open", "120"), (P585, "Buy to Open", "-70")])
    _order(broker, "B-OPEN", T0 + timedelta(minutes=5), [(P585, "Sell to Close", "75"), (P580, "Buy to Open", "-40")])
    # B closes first: it buys back its 585 short — the account is flat on the 585, so the broker
    # labels that buy TO OPEN — and sells its 580.
    _order(broker, "B-CLOSE", T0 + timedelta(minutes=30), [(P585, "Buy to Open", "-20"), (P580, "Sell to Close", "5")])
    _order(broker, "A-CLOSE", T0 + timedelta(minutes=40), [(P590, "Buy to Close", "-30"), (P585, "Sell to Close", "20")])
    await _sync(store, accounts, broker)

    tb = await ledger.trade(b)
    assert tb.status == TradeGroupStatus.CLOSED.value, "B closed by its own net, not by the labels"
    assert tb.realized_pnl == Decimal("20")  # +75 − 40 − 20 + 5
    assert tb.pnl_net == Decimal("20")
    ta = await ledger.trade(a)
    assert ta.status == TradeGroupStatus.CLOSED.value
    assert ta.realized_pnl == Decimal("40")  # +120 − 70 − 30 + 20
    assert await _signed(ledger, store, a) == {P590: 0, P585: 0}
    assert await _signed(ledger, store, b) == {P585: 0, P580: 0}

    pk_b = await store.get_trade_group_id(b)
    exits = [e for e in await store.get_trade_group_events([pk_b]) if e.event_type == "full_exit"]
    assert len(exits) == 1 and exits[0].quantity_change == Decimal("-2")


async def test_the_mirror_a_long_bought_against_a_held_short(ledger, store, accounts):
    """The mirror (``0069`` item 3): A holds the 585 SHORT; B buys the 585, which the broker
    labels *Buy to Close*. It opens a long in B."""
    a = await _registered(ledger, "A-OPEN")
    b = await _registered(ledger, "B-OPEN")
    broker = MockTastyTradeClient()
    _order(broker, "A-OPEN", T0, [(P585, "Sell to Open", "70"), (P580, "Buy to Open", "-40")])
    _order(broker, "B-OPEN", T0 + timedelta(minutes=5), [(P590, "Sell to Open", "120"), (P585, "Buy to Close", "-72")])
    await _sync(store, accounts, broker)

    assert await _signed(ledger, store, a) == {P585: -1, P580: 1}
    assert await _signed(ledger, store, b) == {P590: -1, P585: 1}
    tb = await ledger.trade(b)
    assert tb.status == TradeGroupStatus.OPEN.value
    assert tb.total_premium == Decimal("48")


async def test_a_fill_crossing_zero_closes_to_zero_and_opens_the_rest(ledger, store, accounts):
    """A registered fill of 2 on a group holding 1 the other way: 1 closes, 1 opens. The split
    is in quantity only — the row's whole cash stays on it."""
    g = await _registered(ledger, "O-1", "O-2")
    broker = MockTastyTradeClient()
    _order(broker, "O-1", T0, [(P585, "Buy to Open", "-70")])
    broker.add_order(PlacedOrder(
        id="O-2", account_number="ACCT1", received_at=T0 + timedelta(minutes=5), status="Filled",
        legs=[PlacedLeg(instrument_type="Equity Option", symbol=P585, action="Sell to Close",
                        quantity=Decimal("2"), remaining_quantity=Decimal("0"),
                        fills=[PlacedFill(fill_id="O-2-0", quantity=Decimal("2"), fill_price=Decimal("0.8"),
                                          filled_at=T0 + timedelta(minutes=5))])],
    ))
    broker.add_transaction(BrokerTransaction(
        id="TXN-O-2", account_number="ACCT1", order_id="O-2", symbol=P585, instrument_type="Equity Option",
        transaction_type="Trade", action="Sell to Close", quantity=Decimal("2"), price=Decimal("0.8"),
        value=Decimal("160"), value_effect="Credit", net_value=Decimal("160"), net_value_effect="Credit",
        executed_at=T0 + timedelta(minutes=5), transaction_date=T0.date(),
    ))
    await _sync(store, accounts, broker)

    assert await _signed(ledger, store, g) == {P585: -1}
    t = await ledger.trade(g)
    assert t.status == TradeGroupStatus.OPEN.value
    assert t.realized_pnl is None, "realized P&L is published only at a full close"
    pk = await store.get_trade_group_id(g)
    exits = [e for e in await store.get_trade_group_events([pk]) if e.event_type == "partial_exit"]
    assert len(exits) == 1
    assert exits[0].quantity_change == Decimal("-1")
    assert exits[0].premium_change == Decimal("160"), "no cash split"


async def test_a_resync_changes_nothing(ledger, store, accounts):
    """I1 on the intent path: the same facts pulled and reconciled again move no projection."""
    a = await _registered(ledger, "A-OPEN")
    b = await _registered(ledger, "B-OPEN")
    broker = MockTastyTradeClient()
    _order(broker, "A-OPEN", T0, [(P590, "Sell to Open", "120"), (P585, "Buy to Open", "-70")])
    _order(broker, "B-OPEN", T0 + timedelta(minutes=5), [(P585, "Sell to Close", "75"), (P580, "Buy to Open", "-40")])
    await _sync(store, accounts, broker)
    before = [await ledger.trade(a), await ledger.trade(b)], await ledger.group_positions("main")
    await _sync(store, accounts, broker)
    after = [await ledger.trade(a), await ledger.trade(b)], await ledger.group_positions("main")
    assert before == after
