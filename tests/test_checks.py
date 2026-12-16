"""The invariant checks' runner (zts-lab ``ORDERS.md`` §5.5's stage-1 forms, §5.6): each
predicate clean on a consistent ledger and naming each inconsistency, read-only, on the
in-memory and the SQL store alike. I1 and I5 are also tested over v0's 0DTE path — a fill
re-synced, an expiry (``decisions/0021`` item 10)."""

from __future__ import annotations

import asyncio
import copy
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from tt_ledger.checks import (
    CheckResult,
    check_i1,
    check_i3,
    check_i4,
    check_i5,
    check_i7,
    run,
    signed_broker_positions,
)
from tt_ledger.identity import AccountMapper, PassthroughResolver
from tt_ledger.ingest.broker import BrokerPosition, BrokerTransaction
from tt_ledger.ingest.mock_broker import MockTastyTradeClient
from tt_ledger.ingest.pull import sync_orders, sync_positions, sync_transactions
from tt_ledger.ingest.reconcile import reconcile
from tt_ledger.rows import FillRow, OrderFilter, OrderInput, SecurityRow, TxnRow
from tt_ledger.sdk import LedgerClient
from tt_ledger.store.memory import InMemoryStore

T0 = datetime(2026, 12, 14, 15, 0, tzinfo=UTC)
EXPIRY = date(2026, 12, 14)
NEXT = date(2026, 12, 15)
SHORT = "XSP   261214P00585000"
LONG = "XSP   261214P00580000"


@pytest.fixture
def store(ledger_store):  # noqa: ANN001
    return ledger_store


def _accounts(paper: bool = False) -> AccountMapper:
    nick = "paper_main" if paper else "main"
    return AccountMapper({nick: "ACCT1"}, nickname_to_env={nick: "paper" if paper else "live"})


async def _securities(store) -> None:  # noqa: ANN001
    for sid, strike in ((SHORT, "585"), (LONG, "580")):
        await store.upsert_security(SecurityRow(
            security_id=sid, product_type="OI", underlying="XSP", expiry=EXPIRY,
            strike=Decimal(strike), option_type="P", multiplier=100,
        ))


def _fill(broker: MockTastyTradeClient, order_id: str, sid: str, action: str, cash: str, at: datetime) -> None:
    broker.fill(
        account_number="ACCT1", order_id=order_id, symbol=sid, instrument_type="Equity Option",
        action=action, quantity=Decimal("1"), fill_price=abs(Decimal(cash)) / 100, filled_at=at,
        underlying_symbol="XSP",
    )
    t = broker._transactions["ACCT1"][-1]
    value = Decimal(cash)
    t.value, t.value_effect = abs(value), "Credit" if value >= 0 else "Debit"
    t.commission = Decimal("0.52")
    t.net_value = abs(value) - t.commission if value >= 0 else abs(value) + t.commission
    t.net_value_effect = t.value_effect


async def _sync(store, accounts, broker) -> None:  # noqa: ANN001
    resolver = PassthroughResolver()
    await sync_orders(store, "main", client=broker, accounts=accounts, resolver=resolver)
    await sync_transactions(store, "main", client=broker, accounts=accounts, resolver=resolver)
    await sync_positions(store, "main", client=broker, accounts=accounts, resolver=resolver)
    await reconcile(store, "main")
    await _securities(store)  # the pull's passthrough resolver knows no expiry; the test's rows do


async def _live_spread(store, *, close: bool = False):  # noqa: ANN001
    """A registered XSP put spread on a live account, its broker position as pulled."""
    accounts = _accounts()
    ledger = LedgerClient(store, accounts=accounts, resolver=PassthroughResolver())
    await _securities(store)
    trade = await ledger.open_trade_group("main", strategy_type="vertical", underlying="XSP", reviewed_by="oms")
    for oid in ("E-1", "E-2", "X-1", "X-2"):
        await ledger.record_order(OrderInput(account="main", tt_order_id=oid, trade_group=trade.group_id))
    broker = MockTastyTradeClient()
    _fill(broker, "E-1", SHORT, "Sell to Open", "70", T0)
    _fill(broker, "E-2", LONG, "Buy to Open", "-40", T0)
    positions = [
        BrokerPosition(account_number="ACCT1", symbol=SHORT, quantity=Decimal("1"), quantity_direction="Short",
                       instrument_type="Equity Option", underlying_symbol="XSP"),
        BrokerPosition(account_number="ACCT1", symbol=LONG, quantity=Decimal("1"), quantity_direction="Long",
                       instrument_type="Equity Option", underlying_symbol="XSP"),
    ]
    if close:
        _fill(broker, "X-1", SHORT, "Buy to Close", "-10", T0 + timedelta(hours=1))
        _fill(broker, "X-2", LONG, "Sell to Close", "2", T0 + timedelta(hours=1))
        positions = []
    broker.set_positions("ACCT1", positions)
    await _sync(store, accounts, broker)
    return ledger, broker, accounts, trade.group_id


# ------------------------------------------------------------------------------- the runner


async def test_a_consistent_live_account_has_no_violation(store):
    await _live_spread(store, close=True)
    result = await run(store, "main", session_date=NEXT, now=T0 + timedelta(days=1), broker_positions={})
    assert isinstance(result, CheckResult)
    assert result == [] and result.unread == []


async def test_without_a_fresh_broker_read_i3_is_unread_never_a_pass(store):
    await _live_spread(store)
    result = await run(store, "main", session_date=EXPIRY, now=T0 + timedelta(days=1))
    assert result == [] and result.unread == ["I3"]


async def test_the_runner_writes_nothing():
    store = InMemoryStore()
    ledger, broker, accounts, _ = await _live_spread(store)
    tables = ("_accounts", "_orders", "_legs", "_fills", "_transactions", "_securities", "_positions",
              "_closed_positions", "_trade_groups", "_events", "_balance_snapshots")
    before = {name: copy.deepcopy(getattr(store, name)._rows) for name in tables}
    await run(store, "main", session_date=NEXT, now=T0 + timedelta(days=1))
    assert {name: getattr(store, name)._rows for name in tables} == before


# --------------------------------------------------------------------------------------- I1


async def test_i1_a_resynced_fill_changes_no_projection_and_stays_clean(store):
    ledger, broker, accounts, group_id = await _live_spread(store)
    before = await ledger.trade(group_id), await ledger.group_positions("main")
    await _sync(store, accounts, broker)  # the 0DTE fill pulled again
    assert (await ledger.trade(group_id), await ledger.group_positions("main")) == before
    txns = await store.get_account_transactions("main")
    assert await check_i1(store, "main", txns, paper=False, now=T0 + timedelta(days=1)) == []


async def test_i1_a_fill_row_with_no_transaction_is_a_violation(store):
    await _live_spread(store)
    order = await store.get_order("E-1")
    pairs = await store.query_orders_with_ids(OrderFilter(account="main"))
    pk = next(p for p, o in pairs if o.tt_order_id == "E-1")
    leg = (await store.get_legs_for_orders([pk]))[0]
    await store.upsert_fills([FillRow(fill_id="E-1-extra", order_id=pk, order_leg_id=leg.id,
                                      tt_order_id=order.tt_order_id, quantity=Decimal("1"),
                                      fill_price=Decimal("0.7"), filled_at=T0)])
    txns = await store.get_account_transactions("main")
    found = await check_i1(store, "main", txns, paper=False, now=T0 + timedelta(days=1))
    assert [v.security_id for v in found] == [SHORT, SHORT]  # Σ fills ≠ Σ |q|, and > the leg
    assert found[0].expected == Decimal("2") and found[0].actual == Decimal("1")


async def test_i1_waits_one_sync_interval_for_a_transaction_without_fills(store):
    await _live_spread(store)
    await store.upsert_transactions([TxnRow(
        tt_transaction_id="T-ORPHAN", tt_order_id="E-2", account="main", transaction_type="Trade",
        action="Buy to Open", security_id=LONG, quantity=Decimal("1"), executed_at=T0,
    )])
    txns = await store.get_account_transactions("main")
    # E-2 has a fill row, so it is checked at once: 2 traded against 1 filled.
    found = await check_i1(store, "main", txns, paper=False, now=T0 + timedelta(minutes=1))
    assert [(v.security_id, v.expected, v.actual) for v in found] == [(LONG, Decimal("1"), Decimal("2"))]

    await store.upsert_transactions([TxnRow(
        tt_transaction_id="T-NOFILLS", tt_order_id="X-9", account="main", transaction_type="Trade",
        action="Sell to Close", security_id=LONG, quantity=Decimal("1"), executed_at=T0,
    )])
    ledger = LedgerClient(store, accounts=_accounts(), resolver=PassthroughResolver())
    await ledger.record_order(OrderInput(account="main", tt_order_id="X-9"))
    await store.link_transactions_to_orders("main")
    txns = await store.get_account_transactions("main")
    young = await check_i1(store, "main", txns, paper=False, now=T0 + timedelta(minutes=5))
    assert all(v.detail.find("X-9") < 0 for v in young), "a fill the pull has not reached yet"
    old = await check_i1(store, "main", txns, paper=False, now=T0 + timedelta(minutes=20))
    assert any("X-9" in v.detail for v in old)


# --------------------------------------------------------------------------------------- I3


async def test_i3_names_each_groups_part_when_the_broker_disagrees(store):
    ledger, broker, accounts, group_id = await _live_spread(store)
    broker.set_positions("ACCT1", [
        BrokerPosition(account_number="ACCT1", symbol=SHORT, quantity=Decimal("2"), quantity_direction="Short",
                       instrument_type="Equity Option", underlying_symbol="XSP"),
        BrokerPosition(account_number="ACCT1", symbol=LONG, quantity=Decimal("1"), quantity_direction="Long",
                       instrument_type="Equity Option", underlying_symbol="XSP"),
    ])  # one more short than the ledger has a fact of (a hand order not yet pulled)
    fresh = signed_broker_positions(await broker.get_positions("ACCT1"), PassthroughResolver())
    found = await check_i3(store, "main", await store.get_account_transactions("main"), fresh)
    assert len(found) == 1
    v = found[0]
    assert (v.invariant, v.security_id, v.expected, v.actual) == ("I3", SHORT, -2, -1)
    assert f"{group_id}: -1" in v.detail and "unowned +0" in v.detail


async def test_i3_reads_the_fresh_positions_never_the_stored_table(store):
    """The pull upserts and never clears a position the broker stopped reporting, so the stored
    table keeps a stale row (zts-lab §5.6). I3 compares the fresh read only."""
    ledger, broker, accounts, _ = await _live_spread(store)
    _fill(broker, "X-1", SHORT, "Buy to Close", "-10", T0 + timedelta(hours=1))
    _fill(broker, "X-2", LONG, "Sell to Close", "2", T0 + timedelta(hours=1))
    broker.set_positions("ACCT1", [])
    await _sync(store, accounts, broker)
    stale = {p.security_id: p.quantity for p in await store.get_positions("main")}
    assert stale == {SHORT: Decimal("1"), LONG: Decimal("1")}, "the stored rows the pull left behind"

    fresh = signed_broker_positions(await broker.get_positions("ACCT1"))
    assert fresh == {}
    result = await run(store, "main", session_date=EXPIRY, now=T0 + timedelta(days=1), broker_positions=fresh)
    assert result == [] and result.unread == []


async def test_a_paper_accounts_i3_is_i7_and_never_unread(store):
    await _paper_session(store)
    result = await run(store, "paper_main", session_date=NEXT)
    assert result == [] and result.unread == []


# --------------------------------------------------------------------------------------- I4


async def test_i4_holds_on_a_closed_group_and_catches_a_wrong_net(store):
    ledger, _, _, group_id = await _live_spread(store, close=True)
    t = await ledger.trade(group_id)
    assert t.pnl_net == Decimal("70") - 40 - 10 + 2 - 4 * Decimal("0.52")
    txns = await store.get_account_transactions("main")
    assert await check_i4(store, "main", txns) == []

    bad = replace(txns[0], net_value=txns[0].net_value + Decimal("0.01"))
    await store.upsert_transactions([bad])
    found = await check_i4(store, "main", await store.get_account_transactions("main"))
    assert {v.detail.split(":")[0] for v in found} >= {f"transaction {bad.tt_transaction_id}"}
    assert any("pnl_net" in v.detail for v in found), "the group's figure no longer equals Σ n(t)"


async def test_i4_catches_a_closed_groups_fees(store):
    ledger, _, _, group_id = await _live_spread(store, close=True)
    pk = await store.get_trade_group_id(group_id)
    tg = await store.get_trade_group_by_id(pk)
    await store.upsert_trade_group(replace(tg, total_fees=Decimal("1.04")))
    found = await check_i4(store, "main", await store.get_account_transactions("main"))
    assert any(v.group_id == group_id and "total_fees" in v.detail for v in found)


# --------------------------------------------------------------------------------------- I5


async def test_i5_an_open_leg_past_its_expiry_is_a_violation_until_settled(store):
    ledger, broker, accounts, group_id = await _live_spread(store)
    txns = await store.get_account_transactions("main")
    assert await check_i5(store, "main", txns, session_date=EXPIRY) == [], "not expired yet"
    found = await check_i5(store, "main", txns, session_date=NEXT)
    assert sorted((v.security_id, v.actual) for v in found) == [(LONG, 1), (SHORT, -1)]

    # The broker's expirations post the next morning, each with a closing action.
    for sid, action in ((SHORT, "Buy to Close"), (LONG, "Sell to Close")):
        broker.add_transaction(BrokerTransaction(
            id=f"EXP-{sid[-8:]}", account_number="ACCT1", symbol=sid, instrument_type="Equity Option",
            underlying_symbol="XSP", transaction_type="Receive Deliver", transaction_sub_type="Expiration",
            action=action, quantity=Decimal("1"), price=Decimal("0"), value=Decimal("0"),
            net_value=Decimal("0"), executed_at=datetime(2026, 12, 15, 9, 0, tzinfo=UTC),
            transaction_date=NEXT,
        ))
    broker.set_positions("ACCT1", [])
    await _sync(store, accounts, broker)
    txns = await store.get_account_transactions("main")
    assert await check_i5(store, "main", txns, session_date=NEXT) == []
    assert (await ledger.trade(group_id)).status == "expired"


async def test_i5_a_composed_settlement_needs_its_price(store):
    await _securities(store)
    ledger = LedgerClient(store, accounts=_accounts(), resolver=PassthroughResolver())
    await ledger.import_transactions("main", [
        BrokerTransaction(id="T-1", account_number="ACCT1", symbol=LONG, instrument_type="Equity Option",
                          transaction_type="Trade", action="Buy to Open", quantity=Decimal("1"),
                          value=Decimal("-40"), net_value=Decimal("-40"), executed_at=T0),
        BrokerTransaction(id="lapse-main-1-x", account_number="ACCT1", symbol=LONG,
                          instrument_type="Equity Option", transaction_type="Receive Deliver",
                          transaction_sub_type="Expiration", quantity=Decimal("1"),
                          executed_at=T0 + timedelta(hours=6)),
    ], source_system="tastytrade")
    await _securities(store)
    found = await check_i5(store, "main", await store.get_account_transactions("main"), session_date=NEXT)
    assert [v.detail.split()[2] for v in found] == ["lapse-main-1-x"]


# --------------------------------------------------------------------------------------- I7


async def _paper_session(store) -> tuple[LedgerClient, str]:  # noqa: ANN001
    """``ems-paper``'s writes (``ORDERS.md`` §9): registered orders, one ``Trade`` row per leg
    signed with no effect, imported and rebuilt."""
    accounts = _accounts(paper=True)
    ledger = LedgerClient(store, accounts=accounts, resolver=PassthroughResolver())
    await _securities(store)
    trade = await ledger.open_trade_group("paper_main", strategy_type="vertical", underlying="XSP", reviewed_by="oms")
    for oid in ("P1", "P2"):
        await ledger.record_order(OrderInput(account="paper_main", tt_order_id=oid, trade_group=trade.group_id))

    def leg(oid: str, i: int, sid: str, action: str, cash: str, at: datetime) -> BrokerTransaction:
        return BrokerTransaction(
            id=f"paper-{oid}-{i}", account_number="ACCT1", order_id=oid, symbol=sid,
            instrument_type="Equity Option", underlying_symbol="XSP", transaction_type="Trade",
            action=action, quantity=Decimal("1"), price=abs(Decimal(cash)) / 100,
            value=Decimal(cash), net_value=Decimal(cash), executed_at=at,
        )

    await ledger.import_transactions("paper_main", [leg("P1", 0, SHORT, "Sell to Open", "70", T0),
                                                    leg("P1", 1, LONG, "Buy to Open", "-40", T0)],
                                     source_system="paper")
    await ledger.rebuild_positions("paper_main")
    await ledger.import_transactions("paper_main", [
        leg("P2", 0, SHORT, "Buy to Close", "-10", T0 + timedelta(hours=1)),
        leg("P2", 1, LONG, "Sell to Close", "2", T0 + timedelta(hours=1)),
    ], source_system="paper")
    await ledger.rebuild_positions("paper_main")
    return ledger, trade.group_id


async def test_i7_a_paper_account_equals_its_recomputation(store):
    ledger, group_id = await _paper_session(store)
    assert (await ledger.trade(group_id)).realized_pnl == Decimal("22")
    assert await check_i7(store, "paper_main") == []


async def test_i7_a_stored_figure_that_drifted_is_a_violation(store):
    ledger, group_id = await _paper_session(store)
    pk = await store.get_trade_group_id(group_id)
    tg = await store.get_trade_group_by_id(pk)
    await store.upsert_trade_group(replace(tg, realized_pnl=Decimal("44")))
    found = await check_i7(store, "paper_main")
    assert [(v.group_id, v.expected, v.actual) for v in found] == [(group_id, Decimal("22"), Decimal("44"))]


# --------------------------------------------------------------------------------- reopened


async def test_a_registered_fill_on_a_closed_group_is_reported_reopened(store):
    ledger, broker, accounts, group_id = await _live_spread(store, close=True)
    await ledger.record_order(OrderInput(account="main", tt_order_id="LATE", trade_group=group_id))
    _fill(broker, "LATE", SHORT, "Sell to Open", "8", T0 + timedelta(hours=2))
    broker.set_positions("ACCT1", [BrokerPosition(
        account_number="ACCT1", symbol=SHORT, quantity=Decimal("1"), quantity_direction="Short",
        instrument_type="Equity Option", underlying_symbol="XSP",
    )])
    await _sync(store, accounts, broker)
    t = await ledger.trade(group_id)
    assert (t.status, t.closed_at, t.realized_pnl) == ("open", None, None)
    found = await run(store, "main", session_date=EXPIRY, now=T0 + timedelta(days=1))
    assert [(v.invariant, v.group_id) for v in found] == [("reopened", group_id)]
    assert await run(store, "main", session_date=date(2026, 12, 13), now=T0 + timedelta(days=1)) == []


# ------------------------------------------------------------------------------- the CLI


class _FakeBroker:
    """A stand-in for tt-ledger's tastytrade client: answers ``get_positions`` from a list,
    or fails it. No network."""

    def __init__(self, positions=None, fail: bool = False) -> None:  # noqa: ANN001
        self.positions = positions or []
        self.fail = fail
        self.calls: list[str] = []

    async def get_positions(self, account_number: str):  # noqa: ANN201
        self.calls.append(account_number)
        if self.fail:
            raise RuntimeError("positions read refused (401)")
        return list(self.positions)

    async def close(self) -> None:
        return None


def _cli_setup(tmp_path: Path) -> tuple[list[str], str]:
    from tt_ledger.store.sql import SqlLedgerStore

    accounts_path = tmp_path / "accounts.toml"
    accounts_path.write_text(
        '[trader1]\ndefault = "ACCT1"\nclient_id = "x"\nclient_secret = "x"\nrefresh_token = "x"\n'
        '  [trader1.accounts]\n  ACCT1 = { nickname = "main" }\n'
    )
    url = f"sqlite+aiosqlite:///{tmp_path / 'ledger.db'}"

    async def _seed() -> None:
        store = SqlLedgerStore(url)
        await store.create_all()
        await _live_spread(store)
        await store.dispose()

    asyncio.run(_seed())
    return ["--url", url, "--accounts", str(accounts_path), "check", "--account", "main"], url


_HELD = [
    BrokerPosition(account_number="ACCT1", symbol=SHORT, quantity=Decimal("1"), quantity_direction="Short",
                   instrument_type="Equity Option", underlying_symbol="XSP"),
    BrokerPosition(account_number="ACCT1", symbol=LONG, quantity=Decimal("1"), quantity_direction="Long",
                   instrument_type="Equity Option", underlying_symbol="XSP"),
]


def _with_broker(monkeypatch, fake: _FakeBroker) -> None:  # noqa: ANN001
    from tt_ledger.ingest import tastytrade_client

    monkeypatch.setattr(
        tastytrade_client.TastyTradeClient, "from_login_config",
        classmethod(lambda cls, config, **kw: fake),
    )


def test_the_cli_reads_the_brokers_positions_and_exits_by_the_result(tmp_path: Path, monkeypatch):
    from typer.testing import CliRunner

    from tt_ledger.cli import build_app

    args, _ = _cli_setup(tmp_path)
    fake = _FakeBroker(_HELD)
    _with_broker(monkeypatch, fake)
    runner = CliRunner()
    clean = runner.invoke(build_app(), [*args, "--session-date", "2026-12-14"])
    assert clean.exit_code == 0, clean.output
    assert "0 violation(s)" in clean.output and "UNREAD" not in clean.output
    assert fake.calls == ["ACCT1"], "one read-only positions read, by the account's number"

    dirty = runner.invoke(build_app(), [*args, "--session-date", "2026-12-15"])
    assert dirty.exit_code == 1
    assert dirty.output.count("I5 main") == 2

    fake.positions = _HELD[:1]  # the broker no longer holds the long
    off = runner.invoke(build_app(), [*args, "--session-date", "2026-12-14"])
    assert off.exit_code == 1 and "I3 main" in off.output


def test_a_failed_broker_read_leaves_i3_unread_and_exits_2(tmp_path: Path, monkeypatch):
    from typer.testing import CliRunner

    from tt_ledger.cli import build_app

    args, _ = _cli_setup(tmp_path)
    _with_broker(monkeypatch, _FakeBroker(fail=True))
    result = CliRunner().invoke(build_app(), [*args, "--session-date", "2026-12-14"])
    assert result.exit_code == 2, result.output
    assert "I3 main UNREAD" in result.output and "401" in result.output
    assert "unread: I3" in result.output
