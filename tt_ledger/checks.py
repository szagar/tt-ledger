"""The invariant checks, read-only (``decisions/0021`` item 7; zts-lab ``ORDERS.md`` §5.5, §5.6).

``run(store, account, *, session_date)`` returns every violation of the stage-1 forms tt-ledger
runs — **I1**, **I3**, **I4**, **I5**, **I7** — and of **reopened** (a registered fill that
reopened a closed group, ``decisions/0069``). I2 is a property test only; I6, I8 and I9 join
the order event log and run in zts-live, on ``LedgerClient.order_transactions`` and
``group_orders``. Tolerance is exact equality: quantities are integers, money ``Decimal`` at
the store's scale, compared unrounded.

**I3's broker side is a fresh read** (zts-lab §5.6, the operator, 2026-12-16): the broker's
positions read when the check runs (``GET /accounts/{a}/positions``, read-only), passed as
``broker_positions`` — never the stored ``positions`` table, which the pull upserts and never
clears, so it can keep a row the broker stopped reporting. Without them (not passed, or the
read failed) I3 is **unread** for that run: named in ``CheckResult.unread``, neither a pass
nor a violation.

The runner writes nothing to the store it reads. I7's recomputation loads the account's
facts into an ``InMemoryStore`` and runs tt-ledger's own ``reconcile`` and
``rebuild_positions`` there. zts-live runs it as ``ledger-check`` under the read role and
pages each violation on ``ledger-health``'s channel; ``tt-ledger check`` prints them.

**Run it after a completed sync.** I1's per-order sums compare the pull's fills with the
pull's transactions; between the two pulls of one sync they can differ.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from .enums import Ingest, Origin, TradeGroupEventType, TradeGroupStatus
from .rows import OrderFilter, PnlCrosscheckRow, TradeFilter
from .signed import fees, is_removal, signed_net, signed_open, signed_open_by_group, signed_value

if TYPE_CHECKING:
    from .rows import TradeGroupRow, TxnRow
    from .store import LedgerStore

#: ``PARAMS.md`` ``ledger.sync_interval``: a live order's ``Trade`` transaction younger than
#: this, with no fill row yet, is a fill the pull has not reached — no I1 violation.
DEFAULT_SYNC_INTERVAL = timedelta(minutes=15)

_ZERO = Decimal("0")
_NOT_CLOSED = {TradeGroupStatus.OPEN.value, TradeGroupStatus.UNFILLED.value}
_BROKER_SOURCE = "tastytrade"


@dataclass(frozen=True)
class Violation:
    """One failed predicate. ``security_id`` and ``group_id`` (the group's public UUID) are
    None where the invariant has none; ``expected`` is the side the predicate trusts (the
    broker's position, the recomputation, the fills), ``actual`` the side it checks."""

    invariant: str
    account: str
    security_id: str | None
    group_id: str | None
    expected: Any
    actual: Any
    detail: str

    def render(self) -> str:
        where = " ".join(
            part for part in (
                f"security={self.security_id}" if self.security_id else "",
                f"group={self.group_id}" if self.group_id else "",
            ) if part
        )
        return (
            f"{self.invariant} {self.account} {where} expected={self.expected} "
            f"actual={self.actual}: {self.detail}"
        ).replace("  ", " ")


class CheckResult(list):
    """``run``'s result: a list of ``Violation`` — iterate, ``len`` and compare it as one — plus
    ``unread``, the invariants that were neither checked nor violated this run (``"I3"`` when
    no fresh broker positions were given for a live account). An empty result with an empty
    ``unread`` is a clean run."""

    def __init__(self, violations: Iterable[Violation] = (), unread: Iterable[str] = ()) -> None:
        super().__init__(violations)
        self.unread: list[str] = list(unread)


def signed_broker_positions(positions: Iterable[Any], resolver: Any = None) -> dict[str, Decimal]:
    """The broker's positions (``BrokerPosition``, as ``get_positions`` returns them) as
    ``{security_id: signed quantity}`` — the shape ``run``'s ``broker_positions`` takes.
    ``resolver`` maps the broker's symbol to the ledger's ``security_id`` (the ledger's own
    resolver; the vendor symbol when None)."""
    out: dict[str, Decimal] = {}
    for p in positions:
        sid = resolver.resolve(p.symbol, p.instrument_type).security_id if resolver is not None else p.symbol
        qty = abs(Decimal(p.quantity or 0))
        signed = -qty if (p.quantity_direction or "").lower() == "short" else qty
        out[sid] = out.get(sid, _ZERO) + signed
    return out


async def is_paper(store: "LedgerStore", account: str) -> bool:
    """A paper account (``env = paper`` in the account registry): no broker behind it."""
    row = await store.get_account(account)
    return row is not None and row.env == "paper"


async def run(
    store: "LedgerStore",
    account: str,
    *,
    session_date: date,
    now: datetime | None = None,
    sync_interval: timedelta = DEFAULT_SYNC_INTERVAL,
    broker_positions: Mapping[str, Decimal | int] | None = None,
) -> CheckResult:
    """Every stage-1 invariant tt-ledger runs, over one account. Read-only.

    ``broker_positions`` is the broker's position per ``security_id``, signed (long +,
    short −), read fresh when the check runs (``signed_broker_positions``); a security the
    broker does not report is flat. None leaves a live account's I3 ``unread``."""
    paper = await is_paper(store, account)
    txns = await store.get_account_transactions(account)
    out: list[Violation] = []
    unread: list[str] = []
    out += await check_i1(store, account, txns, paper=paper, now=now, sync_interval=sync_interval)
    if not paper:
        if broker_positions is None:
            unread.append("I3")
        else:
            out += await check_i3(store, account, txns, broker_positions)
    out += await check_i4(store, account, txns)
    out += await check_i5(store, account, txns, session_date=session_date)
    if paper:
        out += await check_i7(store, account)
    out += await check_reopened(store, account, session_date=session_date)
    return CheckResult(out, unread)


# --------------------------------------------------------------------------------------- I1


async def check_i1(
    store: "LedgerStore",
    account: str,
    txns: list["TxnRow"],
    *,
    paper: bool,
    now: datetime | None = None,
    sync_interval: timedelta = DEFAULT_SYNC_INTERVAL,
) -> list[Violation]:
    """I1, a fill or transaction applied once. Transaction ids unique (a paper account,
    which writes no ``order_fills``, checks only this); for a live order with a fill row or
    a ``Trade`` transaction older than ``sync_interval``, per order and security: Σ fill
    quantity = Σ |q(t)| over the order's ``Trade`` transactions, and ≤ Σ leg quantity."""
    out: list[Violation] = []
    for tid in _duplicates(t.tt_transaction_id for t in txns):
        out.append(Violation("I1", account, None, None, 1, "> 1", f"transaction {tid} recorded more than once"))
    if paper:
        return out

    now = now or datetime.now(UTC)
    pairs = await store.query_orders_with_ids(OrderFilter(account=account))
    order_pks = [pk for pk, _ in pairs]
    legs = await store.get_legs_for_orders(order_pks)
    fills = await store.get_fills_for_orders(order_pks)
    for fid in _duplicates(f.fill_id for f in fills):
        out.append(Violation("I1", account, None, None, 1, "> 1", f"fill {fid} recorded more than once"))

    leg_security = {leg.id: leg.security_id for leg in legs}
    leg_qty: dict[tuple[int, str], Decimal] = {}
    for leg in legs:
        key = (leg.order_id, leg.security_id)
        leg_qty[key] = leg_qty.get(key, _ZERO) + abs(leg.quantity or _ZERO)
    fill_qty: dict[tuple[int, str], Decimal] = {}
    for f in fills:
        sid = leg_security.get(f.order_leg_id)
        if f.order_id is None or sid is None:
            continue
        key = (f.order_id, sid)
        fill_qty[key] = fill_qty.get(key, _ZERO) + abs(f.quantity or _ZERO)
    pk_by_tt = {row.tt_order_id: pk for pk, row in pairs if row.tt_order_id}
    txn_qty: dict[tuple[int, str], Decimal] = {}
    oldest_txn: dict[int, datetime] = {}
    for t in txns:
        if t.transaction_type != "Trade" or t.security_id is None:
            continue
        pk = t.order_id if t.order_id is not None else pk_by_tt.get(t.tt_order_id)
        if pk is None:
            continue
        key = (pk, t.security_id)
        txn_qty[key] = txn_qty.get(key, _ZERO) + abs(t.quantity or _ZERO)
        if t.executed_at is not None:
            at = _aware(t.executed_at)
            oldest_txn[pk] = min(oldest_txn.get(pk, at), at)

    has_fill = {pk for pk, _ in fill_qty}
    tt_by_pk = {pk: row.tt_order_id for pk, row in pairs}
    for key in sorted(set(fill_qty) | set(txn_qty), key=lambda k: (k[0], k[1])):
        pk, sid = key
        ripe = pk in has_fill or (pk in oldest_txn and now - oldest_txn[pk] > sync_interval)
        if not ripe:
            continue
        filled, traded = fill_qty.get(key, _ZERO), txn_qty.get(key, _ZERO)
        if filled != traded:
            out.append(Violation(
                "I1", account, sid, None, filled, traded,
                f"order {tt_by_pk.get(pk)}: Σ fill quantity {filled} ≠ Σ |q(t)| of its Trade transactions {traded}",
            ))
        ordered = leg_qty.get(key)
        if ordered is not None and filled > ordered:
            out.append(Violation(
                "I1", account, sid, None, ordered, filled,
                f"order {tt_by_pk.get(pk)}: Σ fill quantity {filled} exceeds the legs' quantity {ordered}",
            ))
    return out


# --------------------------------------------------------------------------------------- I3


async def check_i3(
    store: "LedgerStore", account: str, txns: list["TxnRow"], broker_positions: Mapping[str, Decimal | int],
) -> list[Violation]:
    """I3, the account balances (a live account; a paper one's I3 is I7). Per security: the
    broker's position, read fresh (``broker_positions``; never the stored ``positions``
    table), equals Σ open(g, s) over the account's groups plus the unowned remainder's
    Σ q(t). The detail names each group's part — the assignment ``blocked_no_position``'s
    page carries (``ORDERS.md`` §7.5)."""
    broker = {sid: Decimal(qty) for sid, qty in broker_positions.items()}
    by_group = signed_open_by_group(t for t in txns if t.trade_group_id is not None)
    unowned = signed_open(t for t in txns if t.trade_group_id is None)
    names = await _group_names(store, by_group)

    out: list[Violation] = []
    securities = set(broker) | set(unowned) | {sid for nets in by_group.values() for sid in nets}
    for sid in sorted(securities):
        parts = {names[pk]: nets[sid] for pk, nets in by_group.items() if nets.get(sid)}
        rest = unowned.get(sid, _ZERO)
        ledger = sum(parts.values(), _ZERO) + rest
        held = broker.get(sid, _ZERO)
        if ledger != held:
            shares = ", ".join(f"{g}: {int(q):+d}" for g, q in sorted(parts.items())) or "none"
            out.append(Violation(
                "I3", account, sid, None, int(held), int(ledger),
                f"broker {int(held):+d}; groups {shares}; unowned {int(rest):+d}",
            ))
    return out


# --------------------------------------------------------------------------------------- I4


async def check_i4(store: "LedgerStore", account: str, txns: list["TxnRow"]) -> list[Violation]:
    """I4, net is gross less fees: per transaction n(t) = v(t) − f(t); per ``closed_positions``
    row ``pnl_net`` = ``realized_pnl`` − ``fees``; per closed group ``total_fees`` = Σ f(t)
    and ``pnl_net`` = Σ n(t) over its members — the figure the readers report. A row with no
    ``value`` (tt-ledger's synthesized lapse rows carry ``net_value`` only) has no v(t) to
    compare; a group holding a bare future is priced, not cash, until stage 2
    (``decisions/0072`` item 3) and is listed by ``pnl_crosscheck`` instead."""
    out: list[Violation] = []
    for t in txns:
        if t.value is None or t.net_value is None:
            continue
        n, v, f = signed_net(t), signed_value(t), fees(t)
        if n != v - f:
            out.append(Violation(
                "I4", account, t.security_id, None, v - f, n,
                f"transaction {t.tt_transaction_id}: n(t) ≠ v(t) − f(t) ({v} − {f})",
            ))

    for cp in await store.get_closed_positions(account):
        if cp.pnl_net is None or cp.realized_pnl is None:
            continue
        want = cp.realized_pnl - (cp.fees or _ZERO)
        if cp.pnl_net != want:
            out.append(Violation(
                "I4", account, cp.security_id, None, want, cp.pnl_net,
                f"closed position {cp.opened_at}→{cp.closed_at}: pnl_net ≠ realized_pnl − fees",
            ))

    members: dict[int, list] = {}
    for t in txns:
        if t.trade_group_id is not None:
            members.setdefault(t.trade_group_id, []).append(t)
    futures = await _bare_future_securities(store, txns)
    for pk, rows in sorted(members.items()):
        tg = await store.get_trade_group_by_id(pk)
        if tg is None or tg.status in _NOT_CLOSED:
            continue
        want_fees = sum((fees(t) for t in rows), _ZERO)
        if (tg.total_fees or _ZERO) != want_fees:
            out.append(Violation(
                "I4", account, None, tg.group_id, want_fees, tg.total_fees,
                "closed group: total_fees ≠ Σ f(t) over its transactions",
            ))
        if any(t.security_id in futures for t in rows) or tg.realized_pnl is None:
            continue
        want_net = sum((signed_net(t) for t in rows), _ZERO)
        got_net = tg.realized_pnl - (tg.total_fees or _ZERO)
        if got_net != want_net:
            out.append(Violation(
                "I4", account, None, tg.group_id, want_net, got_net,
                "closed group: pnl_net ≠ Σ n(t) over its transactions (the broker's cash)",
            ))
    return out


# --------------------------------------------------------------------------------------- I5


async def check_i5(
    store: "LedgerStore", account: str, txns: list["TxnRow"], *, session_date: date,
) -> list[Violation]:
    """I5, an expired leg closed by the deadline (run at ``ledger.i5.deadline``): for each
    security whose expiry is before ``session_date``, Σ q(t) over the account's transactions
    on it is 0, and each settlement row among them has its price from a named source. In
    stage 1 a row the broker sent names the broker; a row tt-ledger or a host composed
    (``lapse-…``, ``paper-…``) must carry the price it settled at."""
    by_security: dict[str, list] = {}
    for t in txns:
        if t.security_id is not None:
            by_security.setdefault(t.security_id, []).append(t)
    securities = {s.security_id: s for s in await store.get_securities(sorted(by_security))}
    out: list[Violation] = []
    for sid in sorted(by_security):
        sec = securities.get(sid)
        expiry = getattr(sec, "expiry", None)
        if expiry is None or expiry >= session_date:
            continue
        rows = by_security[sid]
        net = signed_open(rows).get(sid, _ZERO)
        if net != 0:
            out.append(Violation(
                "I5", account, sid, None, 0, int(net),
                f"expired {expiry}, still {int(net):+d} at the deadline of {session_date}",
            ))
        for t in rows:
            if is_removal(t) and not _named_price(t):
                out.append(Violation(
                    "I5", account, sid, None, "a price from a named source", None,
                    f"settlement row {t.tt_transaction_id} carries no price and no broker source",
                ))
    return out


def _named_price(t: "TxnRow") -> bool:
    composed = t.tt_transaction_id.startswith(("lapse-", "paper-")) or t.source_system != _BROKER_SOURCE
    return not composed or t.price is not None


# --------------------------------------------------------------------------------------- I7


_GROUP_FIELDS = ("status", "quantity", "total_premium", "total_fees", "realized_pnl")


async def check_i7(store: "LedgerStore", account: str) -> list[Violation]:
    """I7, a stored projection equals its recomputation (a paper account): its
    ``positions``, ``closed_positions`` and each group's status, quantity, premium, fees and
    realized P&L equal what tt-ledger's own ``reconcile`` and ``rebuild_positions`` compute
    from the same facts, loaded into an in-memory store. The facts are the account's
    transactions, its orders with their registrations (an order recorded at submit with its
    group) and the groups ``open_trade_group`` opened; an operator's correction is not yet a
    fact (stage 2), so a corrected group reads as a difference."""
    recomputed, group_map = await recompute(store, account)
    out: list[Violation] = []

    def _signed_positions(rows: Iterable) -> dict[str, Decimal]:
        result: dict[str, Decimal] = {}
        for p in rows:
            qty = abs(p.quantity or _ZERO)
            if qty:
                result[p.security_id] = -qty if (p.quantity_direction or "").lower() == "short" else qty
        return result

    stored_pos = _signed_positions(await store.get_positions(account))
    fresh_pos = _signed_positions(await recomputed.get_positions(account))
    for sid in sorted(set(stored_pos) | set(fresh_pos)):
        if stored_pos.get(sid, _ZERO) != fresh_pos.get(sid, _ZERO):
            out.append(Violation(
                "I7", account, sid, None, fresh_pos.get(sid, _ZERO), stored_pos.get(sid, _ZERO),
                "positions differ from their recomputation",
            ))

    def _closed(rows: Iterable) -> dict[tuple, tuple]:
        return {
            (c.security_id, _aware(c.opened_at), _aware(c.closed_at)): (c.quantity, c.realized_pnl, c.fees)
            for c in rows
        }

    stored_cp = _closed(await store.get_closed_positions(account))
    fresh_cp = _closed(await recomputed.get_closed_positions(account))
    for key in sorted(set(stored_cp) | set(fresh_cp), key=str):
        if stored_cp.get(key) != fresh_cp.get(key):
            out.append(Violation(
                "I7", account, key[0], None, fresh_cp.get(key), stored_cp.get(key),
                f"closed position {key[1]}→{key[2]} differs from its recomputation (quantity, realized, fees)",
            ))

    for stored_tg, fresh_tg in group_map:
        if fresh_tg is None:
            out.append(Violation(
                "I7", account, None, stored_tg.group_id, "a group with these members", None,
                "the recomputation files this group's transactions differently",
            ))
            continue
        for name in _GROUP_FIELDS:
            want, got = getattr(fresh_tg, name), getattr(stored_tg, name)
            if want != got:
                out.append(Violation(
                    "I7", account, None, stored_tg.group_id, want, got,
                    f"trade group {name} differs from its recomputation",
                ))
    return out


async def recompute(
    store: "LedgerStore", account: str,
) -> tuple["LedgerStore", list[tuple["TradeGroupRow", "TradeGroupRow | None"]]]:
    """The account's facts in a fresh ``InMemoryStore``, reconciled and replayed there; and
    each stored group beside its recomputed twin (the same ``group_id`` for a group
    ``open_trade_group`` opened, the same member transactions for any other), or None."""
    from .ingest.reconcile import reconcile
    from .ingest.replay import rebuild_positions_from_transactions
    from .store.memory import InMemoryStore

    mem = InMemoryStore()
    acct = await store.get_account(account)
    if acct is not None:
        await mem.upsert_account(acct)
    txns = await store.get_account_transactions(account)
    pairs = await store.query_orders_with_ids(OrderFilter(account=account))
    security_ids = sorted(
        {t.security_id for t in txns if t.security_id} | {o.security_id for _, o in pairs if o.security_id}
    )
    for sec in await store.get_securities(security_ids):
        await mem.upsert_security(sec)

    stored_groups: dict[int, TradeGroupRow] = {}
    for trade in await store.unified_trades(TradeFilter(account=account)):
        pk = await store.get_trade_group_id(trade.group_id)
        tg = await store.get_trade_group(trade.group_id)
        if pk is not None and tg is not None:
            stored_groups[pk] = tg
    members: dict[int, set[str]] = {}
    for t in txns:
        if t.trade_group_id is not None:
            members.setdefault(t.trade_group_id, set()).add(t.tt_transaction_id)

    new_pk: dict[int, int] = {}
    for pk, tg in sorted(stored_groups.items()):
        if tg.origin != Origin.ZTS:
            continue
        opened = tg if not members.get(pk) else replace(tg, status=TradeGroupStatus.OPEN.value, closed_at=None, realized_pnl=None)
        new_pk[pk] = await mem.upsert_trade_group(opened)

    await mem.upsert_orders([
        replace(
            o,
            trade_group_id=(
                new_pk.get(o.trade_group_id)
                if o.ingest == Ingest.OMS_SUBMIT and o.trade_group_id is not None
                else None
            ),
        )
        for _, o in pairs
    ])
    await mem.upsert_transactions([
        replace(t, order_id=None, order_leg_id=None, position_id=None, closed_position_id=None, trade_group_id=None)
        for t in txns
    ])
    await reconcile(mem, account)
    await rebuild_positions_from_transactions(mem, account)

    fresh_members: dict[int, set[str]] = {}
    for t in await mem.get_account_transactions(account):
        if t.trade_group_id is not None:
            fresh_members.setdefault(t.trade_group_id, set()).add(t.tt_transaction_id)
    by_members = {frozenset(ids): pk for pk, ids in fresh_members.items()}

    pairs_out: list[tuple[TradeGroupRow, TradeGroupRow | None]] = []
    for pk, tg in sorted(stored_groups.items()):
        if pk in new_pk:
            fresh = await mem.get_trade_group_by_id(new_pk[pk])
        else:
            twin = by_members.get(frozenset(members.get(pk, set())))
            fresh = await mem.get_trade_group_by_id(twin) if twin is not None else None
        pairs_out.append((tg, fresh))
    return mem, pairs_out


# --------------------------------------------------------------------------------- reopened


async def check_reopened(store: "LedgerStore", account: str, *, session_date: date) -> list[Violation]:
    """A registered fill that reopened a group no longer open (``decisions/0069``; §5.6),
    reported for the session it happened in (the event's date)."""
    groups = await store.unified_trades(TradeFilter(account=account))
    pks: dict[int, str] = {}
    for trade in groups:
        pk = await store.get_trade_group_id(trade.group_id)
        if pk is not None:
            pks[pk] = trade.group_id
    out: list[Violation] = []
    for ev in await store.get_trade_group_events(sorted(pks)):
        if ev.event_type != TradeGroupEventType.REOPENED.value or ev.event_at is None:
            continue
        if _aware(ev.event_at).date() != session_date:
            continue
        out.append(Violation(
            "reopened", account, None, pks[ev.trade_group_id], "no fill after the group closed", "a fill",
            ev.notes or "a registered fill reopened the group",
        ))
    return out


# --------------------------------------------------------------------------- the cross-check


async def pnl_crosscheck(store: "LedgerStore", account: str) -> list[PnlCrosscheckRow]:
    """``LedgerClient.pnl_crosscheck``: see its docstring."""
    txns = await store.get_account_transactions(account)
    members: dict[int, list] = {}
    for t in txns:
        if t.trade_group_id is not None:
            members.setdefault(t.trade_group_id, []).append(t)
    futures = await _bare_future_securities(store, txns)
    closed_pnl: dict[int, Decimal] = {}
    for cp in await store.get_closed_positions(account):
        if cp.trade_group_id is not None:
            closed_pnl[cp.trade_group_id] = closed_pnl.get(cp.trade_group_id, _ZERO) + (cp.pnl_net or _ZERO)

    out: list[PnlCrosscheckRow] = []
    for pk, rows in sorted(members.items()):
        tg = await store.get_trade_group_by_id(pk)
        if tg is None:
            continue
        cash = sum((signed_net(t) for t in rows), _ZERO)
        replayed = closed_pnl.get(pk)
        reasons: list[str] = []
        if any(t.security_id in futures for t in rows):
            reasons.append("bare_future_priced")
        if tg.status not in _NOT_CLOSED:
            if replayed is None:
                reasons.append("no_closed_positions")
            elif replayed != cash:
                reasons.append("differs")
        if reasons:
            out.append(PnlCrosscheckRow(
                group_id=tg.group_id, account=account, status=tg.status, cash_pnl_net=cash,
                closed_positions_pnl_net=replayed, reasons=reasons,
            ))
    return out


# ---------------------------------------------------------------------------------- helpers


def _duplicates(values: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    dup: set[str] = set()
    for v in values:
        (dup if v in seen else seen).add(v)
    return sorted(dup)


def _aware(at: datetime | None) -> datetime | None:
    if at is None:
        return None
    return at if at.tzinfo is not None else at.replace(tzinfo=UTC)


async def _group_names(store: "LedgerStore", by_group: dict[int, Any]) -> dict[int, str]:
    names: dict[int, str] = {}
    for pk in by_group:
        tg = await store.get_trade_group_by_id(pk)
        names[pk] = tg.group_id if tg is not None else str(pk)
    return names


async def _bare_future_securities(store: "LedgerStore", txns: list["TxnRow"]) -> set[str]:
    sids = sorted({t.security_id for t in txns if t.security_id})
    return {s.security_id for s in await store.get_securities(sids) if s.product_type == "F"}


__all__ = [
    "DEFAULT_SYNC_INTERVAL",
    "CheckResult",
    "Violation",
    "check_i1",
    "check_i3",
    "check_i4",
    "check_i5",
    "check_i7",
    "check_reopened",
    "is_paper",
    "pnl_crosscheck",
    "recompute",
    "run",
    "signed_broker_positions",
]
