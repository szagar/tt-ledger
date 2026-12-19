"""I1 and I2 as property tests over generated fact streams (``decisions/0021`` item 8; zts-lab
``ORDERS.md`` §5.5's property row), on the in-memory and the SQL store alike.

Each stream is a ladder of registered entries and exits on a few shared strikes — the shape
``decisions/0069`` was raised by: one arm's short lands on another's long wing, so the broker
labels fills by the ACCOUNT's lots while each group files them by its own. The same facts
applied in one batch, or shuffled, duplicated and reconciled in chunks, must give the same
projections (I2); applying them again must change nothing (I1). I3, I4 and I5 hold on the
result.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from tt_ledger.checks import check_i3, check_i4, check_i5
from tt_ledger.identity import AccountMapper, PassthroughResolver
from tt_ledger.ingest.broker import BrokerTransaction
from tt_ledger.rows import OrderInput
from tt_ledger.sdk import LedgerClient
from tt_ledger.store.memory import InMemoryStore

T0 = datetime(2026, 12, 14, 14, 35, tzinfo=UTC)
STRIKES = ["XSP   261214P00580000", "XSP   261214P00585000", "XSP   261214P00590000", "XSP   261214P00595000"]


@dataclass
class Fact:
    order_id: str
    group: int
    txn: BrokerTransaction


def _label(account_net: int, side: int) -> str:
    """The broker's position effect, by the ACCOUNT's lots (``core.effect``'s rule)."""
    verb = "Buy" if side > 0 else "Sell"
    closes = account_net != 0 and (account_net > 0) != (side > 0)
    return f"{verb} to {'Close' if closes else 'Open'}"


def _stream(seed: int) -> tuple[int, list[Fact]]:
    """A ladder of ``n`` groups: each opens a random spread on the shared strikes, and most
    close it later. A leg that would cross zero at the account is left out, as
    ``core.preflight`` refuses it (``decisions/0034`` item 1)."""
    rng = random.Random(seed)
    n = rng.randint(2, 4)
    account: dict[str, int] = {}
    group_net: dict[int, dict[str, int]] = {g: {} for g in range(n)}
    facts: list[Fact] = []
    at = T0

    def leg(g: int, order_id: str, sid: str, signed_qty: int, i: int) -> None:
        nonlocal at
        net = account.get(sid, 0)
        if net != 0 and (net > 0) != (signed_qty > 0) and abs(signed_qty) > abs(net):
            return  # would cross zero at the account: refused before it reaches the broker
        action = _label(net, signed_qty)
        price = Decimal(rng.randint(5, 250)) / 100
        cash = price * 100 * abs(signed_qty)
        fee = Decimal("0.52") * abs(signed_qty)
        credit = signed_qty < 0
        facts.append(Fact(order_id, g, BrokerTransaction(
            id=f"T-{order_id}-{i}", account_number="ACCT1", order_id=order_id, underlying_symbol="XSP",
            symbol=sid, instrument_type="Equity Option", transaction_type="Trade",
            transaction_sub_type=action, action=action, quantity=Decimal(abs(signed_qty)), price=price,
            value=cash, value_effect="Credit" if credit else "Debit",
            net_value=cash - fee if credit else cash + fee, net_value_effect="Credit" if credit else "Debit",
            commission=fee, executed_at=at, transaction_date=at.date(),
        )))
        account[sid] = net + signed_qty
        group_net[g][sid] = group_net[g].get(sid, 0) + signed_qty

    for g in range(n):
        at += timedelta(minutes=rng.randint(1, 20))
        short, long_ = rng.sample(STRIKES, 2)
        qty = rng.randint(1, 2)
        leg(g, f"E{g}", short, -qty, 0)
        leg(g, f"E{g}", long_, qty, 1)
    for g in rng.sample(range(n), rng.randint(1, n)):
        at += timedelta(minutes=rng.randint(1, 20))
        for i, (sid, net) in enumerate(sorted(group_net[g].items())):
            if net:
                leg(g, f"X{g}", sid, -net, i)
    return n, facts


async def _register(ledger: LedgerClient, n: int, facts: list[Fact]) -> list[str]:
    groups = [
        (await ledger.open_trade_group("main", strategy_type="vertical", underlying="XSP", reviewed_by="oms")).group_id
        for _ in range(n)
    ]
    for order_id in dict.fromkeys(f.order_id for f in facts):
        g = next(f.group for f in facts if f.order_id == order_id)
        await ledger.record_order(OrderInput(account="main", tt_order_id=order_id, trade_group=groups[g]))
    return groups


async def _apply(ledger: LedgerClient, txns: list[BrokerTransaction]) -> None:
    await ledger.import_transactions("main", txns, source_system="tastytrade")


async def _projection(ledger: LedgerClient, store, groups: list[str]) -> dict:  # noqa: ANN001
    await ledger.rebuild_positions("main")
    out: dict = {"groups": {}, "positions": {}, "closed": set()}
    for g, group_id in enumerate(groups):
        t = await ledger.trade(group_id)
        pk = await store.get_trade_group_id(group_id)
        members, _ = await ledger.transactions(trade_group_id=pk, limit=1000)
        out["groups"][g] = (
            t.status, t.quantity, t.total_premium, t.total_fees, t.realized_pnl,
            frozenset(m.tt_transaction_id for m in members),
            tuple(sorted((await ledger.signed_open_by_group([pk])).get(pk, {}).items())),
        )
    for p in await ledger.positions("main", open_only=False):
        out["positions"][p.security_id] = (p.quantity, p.quantity_direction)
    for c in await ledger.closed_positions("main"):
        out["closed"].add((c.security_id, c.quantity, c.realized_pnl, c.fees))
    return out


async def _run(store, seed: int, *, shuffle: bool):  # noqa: ANN001
    ledger = LedgerClient(store, accounts=AccountMapper({"main": "ACCT1"}), resolver=PassthroughResolver())
    n, facts = _stream(seed)
    groups = await _register(ledger, n, facts)
    txns = [f.txn for f in facts]
    if not shuffle:
        await _apply(ledger, txns)
    else:
        rng = random.Random(seed * 7919 + 1)
        arrivals = txns + rng.sample(txns, k=len(txns) // 2)  # duplicates
        rng.shuffle(arrivals)
        i = 0
        while i < len(arrivals):
            step = rng.randint(1, 3)
            # A duplicate arrives in a LATER call, never twice in one: v0.1.0's Postgres upsert
            # refuses one statement touching a key twice (CardinalityViolation), a write-path
            # limit this tag does not change.
            chunk = list({t.id: t for t in arrivals[i:i + step]}.values())
            await _apply(ledger, chunk)
            i += step
    return ledger, groups, await _projection(ledger, store, groups)


@pytest.mark.parametrize("seed", range(40))
async def test_i2_the_same_facts_in_any_order_give_the_same_projections(seed):
    _, _, batch = await _run(InMemoryStore(), seed, shuffle=False)
    _, _, shuffled = await _run(InMemoryStore(), seed, shuffle=True)
    assert shuffled == batch


@pytest.mark.parametrize("seed", range(6))
async def test_i2_on_the_sql_store_too(seed, ledger_store):
    """The same comparison within one backend (SQL's ``Money`` keeps six places, so a
    replayed VWAP differs from the in-memory store's in the far digits — not an I2 matter)."""
    _, _, batch = await _run(ledger_store, seed, shuffle=False)
    if not isinstance(ledger_store, InMemoryStore):
        from tt_ledger.schema import metadata

        async with ledger_store._engine.begin() as conn:
            await conn.run_sync(metadata.drop_all)
        await ledger_store.create_all()
        _, _, shuffled = await _run(ledger_store, seed, shuffle=True)
    else:
        _, _, shuffled = await _run(InMemoryStore(), seed, shuffle=True)
    assert shuffled == batch


@pytest.mark.parametrize("seed", range(20))
async def test_i1_applying_the_stream_again_changes_nothing(seed):
    store = InMemoryStore()
    ledger, groups, first = await _run(store, seed, shuffle=False)
    _, facts = _stream(seed)
    await _apply(ledger, [f.txn for f in facts])
    assert await _projection(ledger, store, groups) == first


@pytest.mark.parametrize("seed", range(20))
async def test_i3_i4_i5_hold_on_every_generated_stream(seed):
    store = InMemoryStore()
    await _run(store, seed, shuffle=True)
    txns = await store.get_account_transactions("main")
    # The broker's side: what the generated fills leave the account holding.
    _, facts = _stream(seed)
    held: dict[str, Decimal] = {}
    for f in facts:
        sign = 1 if f.txn.action.startswith("Buy") else -1
        held[f.txn.symbol] = held.get(f.txn.symbol, Decimal(0)) + sign * f.txn.quantity
    assert await check_i3(store, "main", txns, {s: q for s, q in held.items() if q}) == []
    assert await check_i4(store, "main", txns) == []
    # The legs expire 2026-12-14: before then I5 has nothing to say; after it, an open leg
    # is a violation unless its group closed.
    assert await check_i5(store, "main", txns, session_date=date(2026, 12, 14)) == []


@pytest.mark.parametrize("seed", range(20))
async def test_each_group_reads_its_own_fills_signed_sum(seed):
    """``decisions/0069`` item 3: each group's signed open quantity equals its own fills'
    signed sum, whatever the broker labelled them."""
    store = InMemoryStore()
    ledger, groups, proj = await _run(store, seed, shuffle=True)
    n, facts = _stream(seed)
    for g, group_id in enumerate(groups):
        want: dict[str, int] = {}
        for f in facts:
            if f.group == g:
                sign = 1 if f.txn.action.startswith("Buy") else -1
                want[f.txn.symbol] = want.get(f.txn.symbol, 0) + sign * int(f.txn.quantity)
        assert dict(proj["groups"][g][6]) == want
