"""Reconcile broker activity into trade_groups (docs/ingestion.md → Reconcile).

Idempotent; NEVER touches a ``manually_attributed`` group's *membership*. Steps: link
transactions→order by tt_order_id; group ungrouped by (account, executed_at); route each cluster:

* **closing** activity (``* to Close`` trades, or ``Receive Deliver``
  expiration/assignment/exercise rows) that offsets an OPEN group's legs attaches to THAT group
  and emits the matching lifecycle event (``partial_exit`` / ``full_exit`` / ``expiration`` /
  ``assignment`` / ``exercise``); a fully-offset group's status flips
  (closed/expired/assigned/exercised — ``mixed`` when causes differ) and its GROSS
  ``realized_pnl`` (signed across all member transactions, fees added back; bare-futures
  legs price-based instead — ``_group_realized``) plus its lifecycle-complete
  ``total_fees`` are stamped — the same trio convention as ``ClosedPositionRow``
  (gross + fees stored, ``pnl_net`` derived).
* **opening** activity creates a new trade_group (origin=broker, review_status=NEEDS_REVIEW,
  ENTRY event) — the original behavior.
* a cluster that does BOTH against the same underlying is a **roll**: the closes attach to the
  old group (+ ``roll`` event with ``rolled_to_group_id``), the opens become the new group. A
  close-cluster and an open-cluster within ``_ROLL_TOLERANCE`` of each other (same underlying,
  same option type, same quantity) are linked the same way in a post-pass.

Idempotency + the manually_attributed guarantee both fall out of one design choice: a
transaction is a reconcile *candidate* only while its ``trade_group_id`` is still ``None``.
Once any group (manually attributed or not) claims a transaction, it never becomes a candidate
again — there's no separate "is this group protected?" check needed. (Closing activity may
*attach to* a manually-attributed group — that records the group's own lifecycle, it doesn't
re-attribute anything.)
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING

from ..enums import Origin, ReviewStatus, StrategyType, TradeGroupEventType, TradeGroupStatus
from ..rows import ActivityFilter, ActivityRow, EventRow, SyncResult, TradeFilter, TradeGroupRow, TxnRow
from ..signed import is_removal, signed_open, walk
from .replay import net_open_quantities, price_realized_gross

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from ..store import LedgerStore

    #: async (security_id, expiry) -> underlying settlement price, or None when
    #: unresolvable. Receives the lapsing OPTION's security_id; the caller's
    #: resolver owns deriving the underlying and sourcing the price (the
    #: ledger stays market-data-free).
    SettlementPriceResolver = Callable[[str, date], Awaitable[Decimal | None]]

# Transactions executed within this window of each other cluster into one trade_group — covers
# both a single multi-leg order's near-simultaneous fills and a multi-order strategy a human
# legs into by hand (docs/ingestion.md edge case: "several tt_order_ids executed together").
_GROUP_TOLERANCE = timedelta(seconds=5)

# A close-cluster followed by an open-cluster inside this window (same underlying, option type,
# quantity) is a roll legged in as two orders — mirrors the host platform's heuristic.
_ROLL_TOLERANCE = timedelta(seconds=60)

_OPTION_PRODUCT_TYPES = {"OS", "OI", "OF"}

_CLOSING_ACTIONS = {"Sell to Close", "Buy to Close"}
_OPENING_ACTIONS = {"Buy to Open", "Sell to Open"}

# Receive Deliver sub-types that terminate a position without a trade — these transactions carry
# no order-id, so they're admitted as candidates on the sub-type alone.
_RD_EVENT_BY_SUBTYPE = {
    "Expiration": TradeGroupEventType.EXPIRATION,
    "Assignment": TradeGroupEventType.ASSIGNMENT,
    "Cash Settled Assignment": TradeGroupEventType.ASSIGNMENT,
    "Exercise": TradeGroupEventType.EXERCISE,
    "Cash Settled Exercise": TradeGroupEventType.EXERCISE,
}

# The MONEY half of a cash-settled index settlement — the strike-priced partner
# of a bare Assignment / Exercise removal row for the same contracts at the same
# instant. One event, two rows; see ``_settled_quantity``.
_RD_CASH_SETTLED_SUBTYPES = frozenset({"Cash Settled Assignment", "Cash Settled Exercise"})

# TradeGroupStatus a fully-offset group lands on, by the single event type that closed it;
# more than one distinct cause -> MIXED.
_STATUS_BY_EVENT = {
    TradeGroupEventType.FULL_EXIT: TradeGroupStatus.CLOSED,
    TradeGroupEventType.PARTIAL_EXIT: TradeGroupStatus.CLOSED,
    TradeGroupEventType.EXPIRATION: TradeGroupStatus.EXPIRED,
    TradeGroupEventType.ASSIGNMENT: TradeGroupStatus.ASSIGNED,
    TradeGroupEventType.EXERCISE: TradeGroupStatus.EXERCISED,
}


_BARE_ACTIONS = {"Buy", "Sell"}  # futures trade without open/close intent -- direction from context


#: How much account activity past a contract's expiry must exist before a missing
#: broker settlement is synthesized. The default waits for activity on expiry+2:
#: a real settlement row normally arrives T+1, and synthesizing before it lands
#: would race the broker's own truth with a substitute. Accounts with NO broker
#: behind them (paper) have nothing to race and pass ``timedelta(0)`` — see
#: ``synthesize_lapsed_settlements``.
DEFAULT_SETTLE_AFTER = timedelta(days=2)


async def synthesize_lapsed_settlements(
    store: "LedgerStore",
    account: str,
    *,
    settlement_price: "SettlementPriceResolver | None" = None,
    settle_after: timedelta = DEFAULT_SETTLE_AFTER,
    dry_run: bool = False,
    written: "set[str] | None" = None,
) -> "list[TxnRow]":
    """Synthesize the MISSING broker settlement rows for open lots past expiry — per group.

    Some expirations never produce a broker transaction (futures options that
    just vanish; corporate-action re-symbols whose settlement arrives under a
    different security_id). Without one, transaction-driven accounting — group
    nets, group status — can never see the close, even though replay's lapse
    backstop flattens the *position*. This pass recreates the rows the broker
    should have sent and applies them straight to the stuck groups.

    Rules (deterministic, idempotent):
    * open lots come from each OPEN GROUP's own transaction net — never the
      positions table (replay's lapse backstop has already flattened exactly
      these lots) and never the account-level net. Sibling groups routinely
      hold one contract in opposite directions, which zeroes the account net
      while both groups are still open; discovery off that net could not see
      them at all (the 2026-08 MEIC backlog). A real settlement (or a prior
      synthetic one) already nets the GROUP's own book to zero, so re-runs and
      late-arriving broker truth still no-op.
    * clock = the account's own latest transaction, never wall-clock (so a
      replay reproduces the same rows); a lot lapses only once the account has
      activity at ``expiry + settle_after``. The ``timedelta(days=2)`` default
      is the live-broker rule replay's ``_lapse_expired_lot`` also applies: a
      real settlement lands T+1, and synthesizing sooner races the broker's own
      truth with a substitute for it.

      **Paper accounts pass ``timedelta(0)``.** There is no broker behind them,
      so no real settlement will ever arrive and the wait buys nothing — it only
      holds every expiry open for 2 calendar days (4 across a weekend), which is
      how a whole session's groups stayed open with unrecorded P&L. Measured
      2026-08-14: every lapse settlement in the store sat at that +2d floor or
      the weekend-stretched +3/+4. Callers that iterate paper accounts (the host
      expiration job) pass 0; every other caller keeps the default.
    * ONE ROW PER (OPEN GROUP, SECURITY), quantity and SIGN = the group's own
      net, pre-attributed to that group and applied via ``_apply_exit``
      directly — NOT routed through clustering. The same contract is routinely
      held open by several groups (parallel paper strategies on one chain), and
      ``_route_cluster``'s first-match would hand a single whole-quantity
      settlement to one group and leave the rest stuck. Every holding group
      settles, in pk order, whichever way it holds the contract — a short leg
      pays intrinsic and a long leg receives it, so offsetting siblings cancel
      at the account level exactly as they should. A lot whose entry hasn't
      been grouped yet synthesizes on the NEXT pass, once its group exists —
      position-level flattening is already replay's backstop, so nothing is
      lost in between.
    * id = ``lapse-<account>-<group_pk>-<security_id>`` — re-runs upsert the
      same row.
    * **settlement value, never a blind zero for options** (2026-08-07 —
      phantom-full-credit fix): a lapsing OPTION lot (``securities.strike`` +
      ``option_type`` present) settles at INTRINSIC against the underlying's
      settlement price from the injected ``settlement_price`` resolver —
      ``price`` = intrinsic points, ``net_value`` = ±intrinsic × qty ×
      multiplier (long receives, short pays). A zero-price lapse fabricated
      full-credit profits on every ITM expiry (six /ES paper iron flies,
      +$6,230 phantom). When the resolver is absent or returns None the leg
      is SKIPPED — loudly, not fabricated — and re-synthesizes on a later
      pass once a price resolves (stuck-open beats wrong-forever). Non-option
      lots (no strike metadata) keep the legacy zero-lapse.
    * timestamp expiry 21:15Z; replay's ``_effective_delta_price`` offsets
      the open lot exactly like a feed-delivered expiration.

    Returns the synthesized transactions (already written and applied unless
    ``dry_run``); the caller only counts them.
    """
    activity = await store.account_activity(ActivityFilter(account=account))
    last_activity = max((a.executed_at for a in activity if a.executed_at is not None), default=None)
    if last_activity is None:
        return []

    open_groups = await _load_open_groups(store, account)
    group_nets = {group.pk: _group_nets(group) for group in open_groups}

    # Securities still held open by SOME group, from the GROUPS' OWN books --
    # never the account-level net. Sibling groups routinely hold one contract in
    # OPPOSITE directions (a strike that is one ladder rung's short and the next
    # rung's long wing), so the account nets to zero while both groups sit stuck
    # open. Driving discovery off that net made those structurally unsettleable:
    # 134 expired SPXW contracts across three paper accounts were invisible here
    # and stranded 68 MEIC groups over ten sessions (2026-08-03..08-12). Each
    # group settles its own leg at its own sign, which sums back to the
    # account's real exposure by construction.
    held: set[str] = {
        security_id
        for nets in group_nets.values()
        for security_id, group_net in nets.items()
        if group_net != 0
    }

    synthesized: list[TxnRow] = []
    by_group: dict[int, list[ActivityRow]] = {}
    for security_id in sorted(held):
        sec = await store.get_security(security_id)
        expiry = sec.expiry if sec is not None else None
        if expiry is None or last_activity.date() < expiry + settle_after:
            continue

        # Settlement value per contract (points). Options settle at intrinsic
        # against the underlying's settlement price; without a resolvable
        # price we refuse to synthesize (a zero would fabricate full-credit
        # profit on ITM lapses). Non-option lots keep the legacy zero.
        strike = getattr(sec, "strike", None) if sec is not None else None
        option_type = getattr(sec, "option_type", None) if sec is not None else None
        settle_points = Decimal("0")
        if strike is not None and option_type in ("C", "P"):
            settle = (
                await settlement_price(security_id, expiry)
                if settlement_price is not None
                else None
            )
            if settle is None:
                logger.warning(
                    "lapse synthesis SKIPPED %s %s: option lot past expiry but no "
                    "settlement price resolvable — refusing to fabricate a zero-value "
                    "lapse; lot stays open until a price resolves",
                    account,
                    security_id,
                )
                continue
            intrinsic = (
                max(Decimal("0"), settle - strike)
                if option_type == "C"
                else max(Decimal("0"), strike - settle)
            )
            settle_points = intrinsic

        multiplier = (getattr(sec, "multiplier", None) if sec is not None else None) or 1
        for group in sorted(open_groups, key=lambda g: g.pk):
            group_net = group_nets[group.pk].get(security_id, Decimal("0"))
            if group_net == 0:
                continue
            qty = abs(group_net)
            # Long lots receive the settlement value, short lots pay it.
            cash = settle_points * qty * Decimal(multiplier)
            common = {
                "tt_transaction_id": f"lapse-{account}-{group.pk}-{security_id}",
                "account": account,
                "transaction_type": "Receive Deliver",
                "transaction_sub_type": "Expiration",
                "security_id": security_id,
                "underlying": sec.underlying if sec is not None else None,
                "quantity": qty,
                "price": settle_points,
                "net_value": cash if group_net > 0 else -cash,
                "executed_at": datetime.combine(expiry, datetime.min.time(), tzinfo=UTC).replace(
                    hour=21, minute=15
                ),
            }
            synthesized.append(
                TxnRow(
                    tt_order_id=None,
                    description="synthesized lapse: contract expired with no broker settlement row",
                    transaction_date=expiry,
                    trade_group_id=group.pk,
                    **common,
                )
            )
            by_group.setdefault(group.pk, []).append(ActivityRow(trade_group_id=group.pk, **common))

    if synthesized and not dry_run:
        if written is not None:
            written.update(t.security_id for t in synthesized)
        await store.upsert_transactions(synthesized)
        for group in open_groups:
            rows = by_group.get(group.pk)
            if rows:
                await _apply_exit(store, group, rows, rolled_to_pk=None)
        logger.info("synthesized %d lapse settlement(s) for %s", len(synthesized), account)
    return synthesized


async def heal_fully_closed_groups(
    store: "LedgerStore",
    account: str,
    *,
    dry_run: bool = False,
) -> int:
    """Flip status on OPEN groups whose content is already fully closed.

    Every member transaction is present and nets to zero, yet ``status`` stayed
    ``open`` — the closes attached on a code path/rev that skipped the
    ``_apply_exit`` status flip (first seen: paper groups 1023/1024, whose
    2026-07-08 fill imports carried complete open+close pairs). Reconcile
    normally flips status only at the moment NEW closing rows attach, so
    without this pass such a group stays open forever.

    Deterministic + idempotent: status from ``_close_causes`` (``mixed`` when
    causes differ — same rule as ``_apply_exit``), ``closed_at`` = the group's
    last activity, GROSS ``realized_pnl`` + complete ``total_fees`` across
    members (same math as ``_apply_exit``). An ``adjustment`` event records the
    repair.
    A healed group leaves the open set, so re-runs no-op. Returns the number
    of groups healed (counted, not written, under ``dry_run``).
    """
    healed = 0
    for group in await _load_open_groups(store, account):
        if not _group_fully_closed(group):
            continue
        healed += 1
        if dry_run:
            continue
        causes = _group_close_causes(group)
        status = causes.pop() if len(causes) == 1 else TradeGroupStatus.MIXED
        event_ats = [r.executed_at for r in group.rows if r.executed_at is not None]
        closed_at = max(event_ats) if event_ats else None
        tg = await store.get_trade_group_by_id(group.pk)
        if tg is None:
            continue
        realized = await _group_realized(store, group.rows)
        fees = sum((_row_fees(r) for r in group.rows), Decimal("0"))
        await store.upsert_trade_group(
            replace(
                tg, status=status.value, closed_at=closed_at,
                realized_pnl=realized, total_fees=fees,
            )
        )
        await store.add_trade_group_event(
            EventRow(
                trade_group_id=group.pk,
                event_type=TradeGroupEventType.ADJUSTMENT.value,
                event_at=closed_at,
                notes="self-heal: content fully closed but status was open",
            )
        )
        logger.info("healed fully-closed group %d for %s -> %s", group.pk, account, status.value)
    return healed


async def recompute_futures_group_pnl(
    store: "LedgerStore",
    account: str | None = None,
    *,
    dry_run: bool = False,
) -> list[dict]:
    """Re-stamp ``realized_pnl`` on groups holding bare-futures legs whose stored value
    predates the price-based futures semantics (``_group_realized``).

    One-time repair companion to the 2026-08-04 fix: groups already closed under the old
    Σ-signed-gross math keep their settlement-relative numbers forever (reconcile never
    revisits a stamped group), so this walks every group with a stamped ``realized_pnl``,
    recomputes it under current semantics, and rewrites it where it differs — futures-
    containing groups only; a pure premium-settled group recomputes to the identical
    value and is skipped by construction, but is not even recomputed, to keep this
    surgical. ``total_fees`` is untouched (same rows, same fee sum). Idempotent: a second
    run finds nothing to change. Each change records an ``adjustment`` event.

    Returns ``[{"group_pk", "group_id", "account", "old", "new"}]`` for every group
    whose value changed (would change, under ``dry_run``).
    """
    changes: list[dict] = []
    accounts = [account] if account is not None else await _accounts_with_activity(store, None)
    for acct in accounts:
        for trade in await store.unified_trades(TradeFilter(account=acct)):
            if trade.realized_pnl is None:
                continue
            pk = await store.get_trade_group_id(trade.group_id)
            if pk is None:
                continue
            rows = await store.get_group_transactions(pk)
            has_future = False
            for sid in {r.security_id for r in rows if r.security_id is not None}:
                sec = await store.get_security(sid)
                if sec is not None and sec.product_type == "F":
                    has_future = True
                    break
            if not has_future:
                continue
            recomputed = await _group_realized(store, rows)
            if recomputed == trade.realized_pnl:
                continue
            changes.append({
                "group_pk": pk, "group_id": trade.group_id, "account": acct,
                "old": trade.realized_pnl, "new": recomputed,
            })
            if dry_run:
                continue
            tg = await store.get_trade_group_by_id(pk)
            if tg is None:
                continue
            await store.upsert_trade_group(replace(tg, realized_pnl=recomputed))
            await store.add_trade_group_event(
                EventRow(
                    trade_group_id=pk,
                    event_type=TradeGroupEventType.ADJUSTMENT.value,
                    event_at=tg.closed_at,
                    notes=(
                        "recompute: price-based futures realized_pnl "
                        f"({trade.realized_pnl} -> {recomputed})"
                    ),
                )
            )
            logger.info(
                "recomputed futures realized_pnl for group %d (%s): %s -> %s",
                pk, acct, trade.realized_pnl, recomputed,
            )
    return changes


async def find_misattributed_open_groups(store: "LedgerStore", account: str) -> list[dict]:
    """OPEN groups whose every open net is zeroed account-wide — the close is attached elsewhere.

    The "Class B" misattribution shape: the group still shows an open net in some security,
    but the account's full transaction history nets that security to zero, so the offsetting
    rows exist and carry ANOTHER group's ``trade_group_id``. Reconcile cannot repair this —
    attributed rows are never candidates again — and neither lapse synthesis (account net is
    zero) nor the fully-closed heal (the group's own net is NOT zero) applies. It needs an
    operator ``regroup()`` decision, which is why this surfaces in a report instead of being
    auto-fixed. Typical source: a manual close order or settlement spanning lots held by
    several groups (one row, one ``trade_group_id`` column — it cannot split).

    Returns ``[{"group_pk", "group_id", "securities", "covered_by"}]``, ordered by pk.

    ``covered_by`` names the sibling group pks holding an OVER-SIZED close in one of those
    securities — the fill that actually flattened this group — AND only those a merge would
    genuinely resolve: a pk appears iff combining the two groups' rows leaves every security
    netted to zero. So it is not merely a hint about who the counterparty was, it is the
    statement "merging into this group closes both", which is what makes it safe for an
    automated healer to act on rather than only a human.

    This is the pairing signal for the shape where only ONE side is left stuck. Callers used
    to infer the pair from two misattributed groups whose net_open directions were a clean
    open/close — but that inference fails twice over: it is blind to futures (a bare ``Buy``
    / ``Sell`` carries no open/close intent, so a flattened futures group still reads as
    "open" — which is why ``individual`` 4243/4727 were skipped hourly for a week), and once
    the receiving group correctly clamps its close it is no longer misattributed at all, so
    there is no second group left to pair with.
    """
    activity = await store.account_activity(ActivityFilter(account=account))
    account_nets = net_open_quantities(activity)
    rows_by_group: dict[int, list] = {}
    for row in activity:
        pk = getattr(row, "trade_group_id", None)
        if pk is not None:
            rows_by_group.setdefault(pk, []).append(row)
    over_closers = _over_closing_groups(rows_by_group)
    found: list[dict] = []
    for group in await _load_open_groups(store, account):
        group_nets = {sid: n for sid, n in _net_quantities(group.rows).items() if n != 0}
        if group_nets and all(account_nets.get(sid, Decimal("0")) == 0 for sid in group_nets):
            tg = await store.get_trade_group_by_id(group.pk)
            candidates = {
                pk
                for sid in group_nets
                for pk in over_closers.get(sid, ())
                if pk != group.pk
            }
            covered_by = sorted(
                pk
                for pk in candidates
                if _fully_closed(list(group.rows) + rows_by_group.get(pk, []))
            )
            found.append(
                {
                    "group_pk": group.pk,
                    "group_id": tg.group_id if tg is not None else None,
                    "securities": sorted(group_nets),
                    "covered_by": covered_by,
                }
            )
    return sorted(found, key=lambda f: f["group_pk"])


async def find_orphan_settlement_groups(store: "LedgerStore", account: str) -> list[dict]:
    """OPEN groups whose ENTIRE membership is unmatched closes — a settlement that missed its group.

    The shape: a ``Receive Deliver`` expiration/assignment (or a bare trade close) arrives for a
    contract whose group has ALREADY been stamped closed, so ``_route_cluster`` — which only ever
    considers OPEN groups — cannot see the owner and drops the row into ``rest``, where
    ``_create_trade_group`` mints a fresh group with ``status=open`` and an ENTRY event of
    ``+quantity``. A pure close becomes a phantom opening, and nothing holds it.

    It is invisible to both existing healers, which is why it needs its own detector rather than
    a widened predicate on one of them:

    * ``heal_fully_closed_groups`` requires ``_fully_closed``, which demands ``opened_something`` —
      a membership of only closes never opened, so it returns False.
    * ``find_misattributed_open_groups`` keys on a NON-ZERO group net whose account-wide net is
      zero; here ``_group_net_step`` clamps every close against a flat running net to ``None``, so
      the group's net is EMPTY and the ``if group_nets`` guard skips it.

    Seen on ``individual`` 5251: a ``/ESU6`` 7695 call re-opened at 15:36 by an exit that fired
    against an already-flat position, left behind by the 15:40 re-close, and expired at 17:00 —
    85 minutes after its group (4968) had been stamped closed.

    Returns ``[{"group_pk", "group_id", "securities", "covered_by"}]``, ordered by pk.

    ``covered_by`` names the sibling groups — of ANY status, since the owner is typically closed,
    which is the whole reason the row missed it — that still hold a non-zero net in one of those
    securities AND which merging this group into would leave fully closed. As in
    ``find_misattributed_open_groups`` that is a statement ("merging into this group closes both"),
    not a hint, so an automated healer can act on a single unambiguous entry. An empty
    ``covered_by`` means the owner is not in the account's history at all (a settlement for a
    position opened before the ledger's window) — reportable, not mergeable.
    """
    activity = await store.account_activity(ActivityFilter(account=account))
    rows_by_group: dict[int, list] = {}
    for row in activity:
        pk = getattr(row, "trade_group_id", None)
        if pk is not None:
            rows_by_group.setdefault(pk, []).append(row)

    found: list[dict] = []
    for group in await _load_open_groups(store, account):
        position_rows = _ordered_position_rows(group.rows)
        if not position_rows or not all(_is_closing(row) for row in position_rows):
            continue
        # A group holding a real net is Class B's job, not this one; an all-closes membership
        # that still nets nonzero cannot happen (closes clamp), but the guard keeps the two
        # detectors provably disjoint.
        if _net_quantities(group.rows):
            continue
        securities = sorted({row.security_id for row in position_rows})
        covered_by = sorted(
            pk
            for pk, host_rows in rows_by_group.items()
            if pk != group.pk
            and any(_net_quantities(host_rows).get(sid, Decimal("0")) != 0 for sid in securities)
            and _fully_closed(list(host_rows) + list(group.rows))
        )
        tg = await store.get_trade_group_by_id(group.pk)
        found.append(
            {
                "group_pk": group.pk,
                "group_id": tg.group_id if tg is not None else None,
                "securities": securities,
                "covered_by": covered_by,
            }
        )
    return sorted(found, key=lambda f: f["group_pk"])


def _over_closing_groups(rows_by_group: dict[int, list]) -> dict[str, list[int]]:
    """``{security_id: [group_pk, ...]}`` for groups whose attached closing quantity EXCEEDS
    the position they ever held in that security — the signature of one broker fill closing
    lots that belonged to several groups.

    Measured against ``_peak_exposures`` rather than the group's net: the net is clamped (a
    group cannot go short what it never opened), so it can no longer show the overshoot at
    all. The peak is what the group genuinely held; anything the closes carry beyond it went
    to a sibling.
    """
    over: dict[str, list[int]] = {}
    for pk, rows in rows_by_group.items():
        peaks = _peak_exposures(rows)
        closed_qty: dict[str, Decimal] = {}
        for row in _ordered_position_rows(rows):
            if _is_closing(row) or row.action in _BARE_ACTIONS:
                sid = row.security_id
                closed_qty[sid] = closed_qty.get(sid, Decimal("0")) + abs(row.quantity)
        for sid, qty in closed_qty.items():
            if qty > peaks.get(sid, Decimal("0")):
                over.setdefault(sid, []).append(pk)
    return over


def _is_nontrade_close(row) -> bool:  # noqa: ANN001 -- ActivityRow | TxnRow (duck-typed)
    return row.transaction_type == "Receive Deliver" and row.transaction_sub_type in _RD_EVENT_BY_SUBTYPE


def _settled_quantity(rd_rows: list) -> Decimal:
    """Contracts a settlement event actually retired, per security.

    A cash-settled index settlement arrives as TWO rows for the SAME contracts:
    the bare ``Assignment`` / ``Exercise`` removal row and its ``Cash Settled …``
    money partner. Summing both double-counted the event's quantity_change (an
    XSP 773 put assigned 1 lot recorded -2 against an entry of +1). The removal
    row is the contract count; the money row only prices it. Equity and futures
    options send the removal row alone, and repeat settlements of one security
    on the same pass still add up.

    ``_net_quantities`` already clamps the redundant row to zero, so this is the
    display/audit field only — no group's status or P&L moved either way."""
    by_security: dict[tuple[str | None, bool], Decimal] = {}
    for r in rd_rows:
        if r.quantity is None:
            continue
        is_money_row = r.transaction_sub_type in _RD_CASH_SETTLED_SUBTYPES
        key = (r.security_id, is_money_row)
        by_security[key] = by_security.get(key, Decimal("0")) + abs(r.quantity)
    securities = {sid for sid, _ in by_security}
    return sum(
        (
            by_security.get((sid, False)) or by_security.get((sid, True), Decimal("0"))
            for sid in securities
        ),
        Decimal("0"),
    )


def _is_delivery(row) -> bool:  # noqa: ANN001
    """A Receive Deliver row with a trade-like action: the position leg of an option
    assignment/exercise (the delivered future/shares), or an ACAT-style transfer. Carries no
    order-id, so it must be admitted as a candidate on its own shape."""
    return (
        row.transaction_type == "Receive Deliver"
        and row.action in (_OPENING_ACTIONS | _CLOSING_ACTIONS | _BARE_ACTIONS)
    )


def _is_closing(row) -> bool:  # noqa: ANN001
    return row.action in _CLOSING_ACTIONS or _is_nontrade_close(row)


def _action_delta(row) -> Decimal:  # noqa: ANN001
    """Signed position delta of a trade-like row (buys +, sells -)."""
    qty = abs(row.quantity or Decimal("0"))
    return -qty if (row.action or "").strip().lower().startswith("sell") else qty


def _group_net_step(current: Decimal, row) -> Decimal | None:  # noqa: ANN001
    """The group's running net in one security after ``row`` — or None when the row does not
    move it (cash-only, or a close against a flat group net).

    A CLOSE CLAMPS AT WHAT THE GROUP HOLDS. Settlements always did; trade closes did not, and
    that asymmetry is a bug with a name: one broker fill routinely closes lots held by SEVERAL
    groups, but a transaction carries exactly one ``trade_group_id``, so the whole row lands on
    the first group it offsets. Unclamped, a group that only ever bought 1 and received a
    "Sell 2" concluded it was SHORT 1 — never fully closed, never stamped with its realized
    P&L, stuck open forever, while the sibling the other contract came from stayed open too
    (``individual`` groups 4243/4727: two /ES lots delivered by put-calendar assignments on
    different days, flattened by one ``Sell 2``; both stuck, ~$9.6k of realized loss invisible
    to every per-group roll-up). ``_route_cluster``'s own fallback comment already promised
    this — "attaching there is harmless (nets clamp)" — the walk just never did it.

    So a group's close can drive its net toward zero and stop. The excess belongs to the
    sibling groups the same fill covered; finding them is ``find_misattributed_open_groups``'s
    job, because moving it is a ``regroup()`` decision (one row cannot split).

    This is group grain ONLY. Replay's account-level walk deliberately flips through zero —
    there, a close beyond the current lot IS a real fill whose opening counterpart the walk
    also saw. A GROUP has no such counterpart: it never opened the side it would flip to.
    """
    if getattr(row, "transaction_type", None) == "Money Movement":
        return None
    if _is_nontrade_close(row):
        if current == 0:
            return None
        qty = min(abs(row.quantity), abs(current))
        return current - qty if current > 0 else current + qty
    if not row.action:
        return None
    delta = _action_delta(row)
    closes = row.action in _CLOSING_ACTIONS or (
        row.action in _BARE_ACTIONS and current != 0 and current * delta < 0
    )
    if not closes:
        return current + delta
    if current == 0:
        return None
    qty = min(abs(delta), abs(current))
    return current - qty if current > 0 else current + qty


def _ordered_position_rows(rows: list) -> list:
    return sorted(
        (r for r in rows if r.security_id and r.quantity is not None),
        key=lambda r: (r.executed_at is None, r.executed_at),
    )


def _net_quantities(rows: list) -> dict[str, Decimal]:
    """Net signed position per security from a group's member rows, walked in time order:
    opening rows apply their action-signed delta; closes and settlements offset the running
    net toward zero and STOP there (see ``_group_net_step``); cash-only rows are ignored."""
    net: dict[str, Decimal] = {}
    for r in _ordered_position_rows(rows):
        stepped = _group_net_step(net.get(r.security_id, Decimal("0")), r)
        if stepped is not None:
            net[r.security_id] = stepped
    return net


def _peak_exposures(rows: list) -> dict[str, Decimal]:
    """Peak |running net| per security — the position size the group actually HELD, walked
    with the same rules as ``_net_quantities`` (one shared step, so the two can never
    disagree). This is the classification-grade quantity: per-row quantities misread
    scale-ins (1 + 3 = two legs, not a 4-lot), partial fills (2 filled as 1+1 = a "ratio"),
    and closes (open + close = a two-leg "spread")."""
    net: dict[str, Decimal] = {}
    peak: dict[str, Decimal] = {}
    for r in _ordered_position_rows(rows):
        stepped = _group_net_step(net.get(r.security_id, Decimal("0")), r)
        if stepped is None:
            continue
        net[r.security_id] = stepped
        peak[r.security_id] = max(peak.get(r.security_id, Decimal("0")), abs(stepped))
    return peak


def _is_opening(row) -> bool:  # noqa: ANN001
    return row.action in _OPENING_ACTIONS


def _signed_net(row) -> Decimal:  # noqa: ANN001
    """``net_value`` with its effect applied: TT sends a magnitude + Credit/Debit; fixtures and
    some feeds carry an already-signed value with no effect — only an explicit Debit negates."""
    net = row.net_value or Decimal("0")
    return -net if getattr(row, "net_value_effect", None) == "Debit" else net


def _row_fees(row) -> Decimal:  # noqa: ANN001
    """Every fee TT itemizes on one transaction (missing fields count as zero)."""
    return (
        (getattr(row, "commission", None) or Decimal("0"))
        + (getattr(row, "clearing_fees", None) or Decimal("0"))
        + (getattr(row, "regulatory_fees", None) or Decimal("0"))
        + (getattr(row, "proprietary_index_option_fees", None) or Decimal("0"))
    )


def _signed_gross(row) -> Decimal:  # noqa: ANN001
    """The transaction's signed GROSS value — fees added back onto the broker's net.

    TT's ``net_value`` bakes fees in on both sides (a credit is value − fees, a debit's
    magnitude is value + fees), so signed net + fees == signed gross for either effect.
    This is the group-level ``realized_pnl`` term: gross with ``total_fees`` stored
    beside it and ``pnl_net`` DERIVED (``TradeRow.pnl_net``), mirroring the
    ``ClosedPositionRow`` trio. Summing ``_signed_net`` here instead double-counted
    fees in every downstream ``realized_pnl - total_fees`` (found 2026-07-30 via the
    excursion backfill's realized cross-check: group 2542 fills +$7.00, fees $4.96,
    stored 2.04 — and zero-fee paper groups masked the defect everywhere else).

    NOT valid for bare futures — their transaction values are settlement-relative
    (``_group_realized`` routes those legs through ``price_realized_gross`` instead)."""
    return _signed_net(row) + _row_fees(row)


async def _group_realized(store: "LedgerStore", rows: "list") -> Decimal:
    """GROSS realized P&L across one group's member transactions — the value stamped on
    ``trade_groups.realized_pnl`` (``total_fees`` beside it, ``pnl_net`` derived).

    Premium-settled legs (options, equities, crypto): Σ ``_signed_gross`` — the broker's
    cash values with fees added back. Bare-futures legs (``securities.product_type``
    ``"F"``): price-based per security via ``price_realized_gross``, because TastyTrade
    pays futures P/L through daily ``Money Movement / Mark to Market`` rows that are
    position-level and never group members — the member transactions carry only
    settlement-relative fragments (and Receive Deliver deliveries carry intrinsic-vs-
    settle values), so summing them books economically meaningless numbers on any
    futures group held across a 17:00 ET settlement. Found 2026-08-04: a delivered
    short /ESM6 6600 covered at 6625 showed +14,887.50 for a $1,250 loss.

    Multiplier from the securities dimension; absent → 1, the same per-unit convention
    replay's ``closed_positions`` walk uses. ``rows`` duck-types ``ActivityRow``/``TxnRow``.
    """
    securities: dict[str, object] = {}
    futures_rows: dict[str, list] = {}
    total = Decimal("0")
    for row in rows:
        sid = row.security_id
        if sid is not None and sid not in securities:
            securities[sid] = await store.get_security(sid)
        sec = securities.get(sid) if sid is not None else None
        if sec is not None and getattr(sec, "product_type", None) == "F":
            futures_rows.setdefault(sid, []).append(row)
        else:
            total += _signed_gross(row)
    for sid, sec_rows in futures_rows.items():
        multiplier = getattr(securities[sid], "multiplier", None) or 1
        total += price_realized_gross(sec_rows, multiplier, clamp_closes=True)
    return total


async def reconcile(
    store: "LedgerStore",
    account: str | None = None,
    *,
    since: date | None = None,
    settlement_price: "SettlementPriceResolver | None" = None,
    settle_after: timedelta = DEFAULT_SETTLE_AFTER,
    dry_run: bool = False,
    written: "set[str] | None" = None,
) -> "SyncResult":
    """Link → group → classify → create trade_groups, for ``account`` (every account with
    activity in range when ``account`` is omitted).

    ``settle_after`` tunes only the lapse-synthesis clock (see
    ``synthesize_lapsed_settlements``); pass ``timedelta(0)`` for accounts with no
    broker behind them.

    ``dry_run`` skips the trade_group-creation writes (upsert, attach, attribution, event) but
    still runs the link step — deterministic exact-match linking is always safe to apply, and
    skipping it would make the dry-run preview undercount candidates.

    ``written`` collects the securities of the settlements this pass synthesizes: new transactions
    the positions do not show until those securities are rebuilt.
    """
    result = SyncResult()
    accounts = [account] if account is not None else await _accounts_with_activity(store, since)

    for acct in accounts:
        try:
            await store.link_transactions_to_orders(acct)
            # self-heal the reverse edge: orders whose member transactions were grouped in an
            # earlier pass but whose own trade_group_id is unset (e.g. rows re-synced before
            # the preserve-on-resync fix, or created after their transactions were grouped)
            await store.link_orders_to_groups(acct)
            # and the closed_positions ⋈ trade_groups edge (from the closing
            # order) — runs after orders are attributed above, so it backfills
            # the direct column the replay path never writes.
            await store.link_closed_positions_to_groups(acct)

            # Self-heal: recreate the settlement rows the broker never sent for
            # open lots past expiry and apply them straight to the stuck groups
            # (pre-attributed — they never enter the candidate/cluster path).
            synthesized = await synthesize_lapsed_settlements(
                store,
                acct,
                settlement_price=settlement_price,
                settle_after=settle_after,
                dry_run=dry_run,
                written=written,
            )
            result.transactions += len(synthesized)

            activity = await store.account_activity(ActivityFilter(account=acct, start=since))
            candidates = [
                a for a in activity
                if a.trade_group_id is None
                and (a.order_id is not None or _is_nontrade_close(a) or _is_delivery(a))
            ]

            open_groups = await _load_open_groups(store, acct)
            exits: list[_AppliedExit] = []   # for the cross-cluster roll post-pass
            created: list[_CreatedGroup] = []

            for cluster in _cluster_by_time(candidates):
                cluster = await _apply_intent_rows(store, open_groups, cluster, dry_run=dry_run)
                if not cluster:
                    continue
                buckets, rest = _route_cluster(open_groups, cluster)

                new_pk: int | None = None
                if rest:
                    if not dry_run:
                        new_pk = await _create_trade_group(store, acct, rest)
                        created.append(_CreatedGroup(pk=new_pk, rows=list(rest)))
                        open_groups.append(_OpenGroup(pk=new_pk, rows=list(rest)))
                    result.trade_groups += 1

                if not dry_run:
                    for group, rows in buckets:
                        # closes + opens in ONE cluster against the same underlying = a roll
                        rolled_to = new_pk if new_pk is not None and _same_underlying(rows, rest) else None
                        # an assignment/exercise whose delivered position (the option's
                        # underlying) landed in the rest-created group gets a continuation link
                        delivery = (
                            new_pk
                            if new_pk is not None and await _delivers_underlying(store, rows, rest)
                            else None
                        )
                        applied = await _apply_exit(
                            store, group, rows, rolled_to_pk=rolled_to, delivery_pk=delivery,
                        )
                        exits.append(applied)
                        if applied.fully_closed:
                            open_groups.remove(group)

            if not dry_run:
                await _link_cross_cluster_rolls(store, exits, created)

            # Self-heal: legacy groups whose content is fully closed but whose
            # status flip never happened (closes attached outside _apply_exit).
            result.healed_groups += await heal_fully_closed_groups(store, acct, dry_run=dry_run)
        except Exception as exc:  # noqa: BLE001 - one account's failure must not abort the rest
            result.errors.append(f"{acct}: {exc}")
            logger.warning("reconcile failed for %s: %s", acct, exc)

    return result


async def _accounts_with_activity(store: "LedgerStore", since: date | None) -> list[str]:
    activity = await store.account_activity(ActivityFilter(start=since))
    return sorted({row.account for row in activity})


def _cluster_by_time(rows: "list[ActivityRow]") -> "list[list[ActivityRow]]":
    dated = sorted((r for r in rows if r.executed_at is not None), key=lambda r: r.executed_at)
    undated = [r for r in rows if r.executed_at is None]  # can't window these -- each is its own group

    clusters: list[list["ActivityRow"]] = []
    for row in dated:
        if clusters and (row.executed_at - clusters[-1][-1].executed_at) <= _GROUP_TOLERANCE:
            clusters[-1].append(row)
        else:
            clusters.append([row])
    clusters.extend([row] for row in undated)
    return clusters


# --------------------------------------------------------------------- exit / roll machinery


@dataclass(eq=False)
class _OpenGroup:
    """An OPEN trade_group + its member rows (``TxnRow`` when loaded from the store,
    ``ActivityRow`` when created earlier in this same run — the two are duck-type-compatible
    for every field the quantity/premium math reads)."""

    pk: int
    rows: list
    #: On the intent path (opened by ``open_trade_group``, ``origin=zts``): its open or close,
    #: status and full close come from its plain Σ q(t) (``decisions/0069``; zts-lab
    #: ``ORDERS.md`` §5.6). A group routed heuristically keeps stage 1's clamped walk.
    intent: bool = False

    def security_ids(self) -> set[str]:
        return {r.security_id for r in self.rows if r.security_id}

    def extend_unique(self, rows: "list") -> None:
        """Add ``rows`` as members, skipping any transaction already held.

        ``rows`` is loaded from the store's CURRENT membership, so a row can arrive
        here twice whenever two reconcile passes overlap: reconcile is account-scoped
        and every fill triggers one, so two orders filling in the same instant race.
        Pass B can read ``account_activity`` while a row is still unattached and then
        load its ``rows`` after pass A commits the attach — the row is then both
        already-a-member and in the incoming cluster. Counting it twice doubles
        whatever is recomputed from ``rows`` (the group header via
        ``_refresh_group_financials``, realized P&L and exit events via
        ``_apply_exit``), which is how 256 paper groups came to claim exactly double
        their own fills before this guard existed (2026-07-24 .. 2026-09-08, the
        co-located same-minute MEIC arms worst hit). Membership is a set keyed by
        transaction id; adding a member twice must be a no-op.
        """
        known = {r.tt_transaction_id for r in self.rows}
        self.rows.extend(r for r in rows if r.tt_transaction_id not in known)


@dataclass
class _CreatedGroup:
    pk: int
    rows: list


@dataclass
class _AppliedExit:
    group: "_OpenGroup"
    rows: list
    fully_closed: bool
    rolled: bool
    closed_at: "object"  # datetime | None


async def _load_open_groups(store: "LedgerStore", account: str) -> "list[_OpenGroup]":
    groups: list[_OpenGroup] = []
    for trade in await store.unified_trades(TradeFilter(account=account, status=TradeGroupStatus.OPEN.value)):
        pk = await store.get_trade_group_id(trade.group_id)
        if pk is None:
            continue
        groups.append(
            _OpenGroup(
                pk=pk, rows=list(await store.get_group_transactions(pk)),
                intent=trade.origin == Origin.ZTS,
            )
        )
    return groups


async def _apply_intent_rows(
    store: "LedgerStore", open_groups: "list[_OpenGroup]", cluster: "list[ActivityRow]", *, dry_run: bool,
) -> "list[ActivityRow]":
    """Route rows whose ORDER was pre-attributed to a trade_group at submit time
    (``record_order(trade_group=...)``): opening fills attach as members (their group's ENTRY
    event already exists) and refresh the group's fill-derived financials; closing fills go
    through the normal exit machinery against that group. Returns the rows reconcile still
    needs to route heuristically."""
    intent: dict[int, list["ActivityRow"]] = {}
    remaining: list["ActivityRow"] = []
    for row in cluster:
        if row.order_trade_group_id is not None:
            intent.setdefault(row.order_trade_group_id, []).append(row)
        else:
            remaining.append(row)
    if dry_run or not intent:
        return remaining

    for pk, rows in intent.items():
        group = await _group_for_pk(store, open_groups, pk)
        if group is None:  # the order points at a group that no longer exists -- fall back
            remaining.extend(rows)
            continue
        if group.intent:
            await _apply_intent_fills(store, open_groups, group, rows)
            continue
        opening = [r for r in rows if not _is_closing(r)]
        closing = [r for r in rows if _is_closing(r)]
        if opening:
            await store.attach_transactions_to_trade_group([r.tt_transaction_id for r in opening], group.pk)
            group.extend_unique(opening)
            await _refresh_group_financials(store, group)
        if closing:
            applied = await _apply_exit(store, group, closing, rolled_to_pk=None)
            if applied.fully_closed and group in open_groups:
                open_groups.remove(group)
    return remaining


async def _group_for_pk(store: "LedgerStore", open_groups: "list[_OpenGroup]", pk: int) -> "_OpenGroup | None":
    for g in open_groups:
        if g.pk == pk:
            return g
    tg = await store.get_trade_group_by_id(pk)
    if tg is None:
        return None
    group = _OpenGroup(
        pk=pk, rows=list(await store.get_group_transactions(pk)), intent=tg.origin == Origin.ZTS,
    )
    open_groups.append(group)
    return group


async def _refresh_group_financials(store: "LedgerStore", group: "_OpenGroup") -> None:
    """Refine an intent group's fill-derived fields from its actual member transactions.
    Attribution and submit-time intent (strategy_type, targets, max profit/loss) are never
    touched; sparse fields (underlying/security_id/executed_at) fill in only when unset."""
    tg = await store.get_trade_group_by_id(group.pk)
    if tg is None:
        return
    fields = await compute_group_fields(store, group.rows, plain=group.intent)
    await store.upsert_trade_group(
        replace(
            tg,
            total_premium=fields["total_premium"],
            total_fees=fields["total_fees"],
            quantity=fields["quantity"],
            leg_count=fields["leg_count"],
            underlying=tg.underlying or fields["underlying"],
            security_id=tg.security_id or fields["security_id"],
            strategy_type=tg.strategy_type or fields["strategy_type"],
            executed_at=fields["executed_at"] or tg.executed_at,
        )
    )


def _route_cluster(
    open_groups: "list[_OpenGroup]", cluster: "list[ActivityRow]",
) -> "tuple[list[tuple[_OpenGroup, list[ActivityRow]]], list[ActivityRow]]":
    """Split a cluster into per-open-group closing buckets + the rest (which opens a new group).

    A closing row routes to the first open group still holding an OFFSETTING NET in its
    security — long for ``Sell to Close``, short for ``Buy to Close``, either for a settlement
    (no action) — and the group's remaining net is drawn down as rows are assigned, so several
    closes in one cluster spread across the several groups they offset instead of first-match
    piling them all onto one (two same-instant expirations, one lot each in groups 251/252,
    both landed on 251 and left 252 stuck open forever). A closing row no group has net for
    (history doesn't reach the entry, or the broker over-closes) falls back to the first group
    whose MEMBERSHIP includes the security — attaching there is harmless (nets clamp) and beats
    orphaning it into a junk rest-group; with no membership match either, it falls into ``rest``
    like any opener — and if that row was a CLOSE, the group minted for it is the orphan-settlement
    shape ``find_orphan_settlement_groups`` reports (the owner is closed, so it isn't here to match).
    """
    buckets: list[tuple[_OpenGroup, list["ActivityRow"]]] = []
    by_id: dict[int, list["ActivityRow"]] = {}
    rest: list["ActivityRow"] = []
    remaining = {id(g): _group_nets(g) for g in open_groups}  # drawn down per assignment

    def _draw_down(sid: str, quantity: Decimal, delta: "Decimal | None") -> "_OpenGroup | None":
        """Consume ``quantity`` of a closing row against every open group it offsets, in
        order, and return the FIRST one (the row can only carry one ``trade_group_id``).

        The excess past that first group used to be applied to it in full, driving its net
        THROUGH zero and leaving it looking short something it never opened. Draw down only
        what each group holds and carry the remainder to the next — so ``remaining`` tells
        the truth for later rows in this same cluster, and the groups the row also covered
        are left with a zero net rather than a stale one.

        Those later groups still get no ROW, so they stay open; that residue is the Class B
        shape ``find_misattributed_open_groups`` reports for an operator ``regroup()``.
        """
        left = abs(quantity)
        first: _OpenGroup | None = None
        for g in open_groups:
            net = remaining[id(g)].get(sid)
            if not net or (delta is not None and net * delta >= 0):
                continue
            take = min(left, abs(net))
            remaining[id(g)][sid] = net - take if net > 0 else net + take
            if first is None:
                first = g
            left -= take
            if left <= 0:
                break
        return first

    for row in cluster:
        group = None
        if row.security_id is not None:
            sid = row.security_id
            if _is_closing(row):
                # settlements carry no action -> any nonzero net; trade closes must offset
                delta = _action_delta(row) if row.action else None
                group = _draw_down(sid, row.quantity or Decimal("0"), delta)
                if group is None:
                    group = next((g for g in open_groups if sid in g.security_ids()), None)
            elif row.action in _BARE_ACTIONS:
                # a bare futures Buy/Sell closes when an open group holds the OPPOSITE
                # position in that security (e.g. covering an assignment-delivered short);
                # same-sign or no holder -> it opens/extends nothing here, falls to rest.
                group = _draw_down(sid, row.quantity or Decimal("0"), _action_delta(row))
        if group is None:
            rest.append(row)
            continue
        if id(group) not in by_id:
            bucket: list["ActivityRow"] = []
            by_id[id(group)] = bucket
            buckets.append((group, bucket))
        by_id[id(group)].append(row)
    return buckets, rest


def _fully_closed(rows: list) -> bool:
    """Every security the group traded has netted back to zero (signed walk -- so bare futures
    Buy/Sell round-trips and assignment deliveries count, not just ``* to Open/Close`` pairs).
    A group whose only activity is unmatched closes (window artifacts) is NOT "fully closed" --
    it never opened."""
    net = _net_quantities(rows)
    if not net:
        return False
    opened_something = any(_is_opening(r) or r.action in _BARE_ACTIONS for r in rows)
    return opened_something and all(qty == 0 for qty in net.values())


def _close_causes(rows: list) -> "set[TradeGroupStatus]":
    causes: set[TradeGroupStatus] = set()
    net = _net_quantities(rows)
    for r in rows:
        # settlement identity first: TT sometimes stamps an action ("Sell to Close") on a
        # Receive Deliver expiration row — it's still an expiration, not a trade close
        if _is_nontrade_close(r):
            causes.add(_STATUS_BY_EVENT[_RD_EVENT_BY_SUBTYPE[r.transaction_sub_type]])
        elif r.action in _CLOSING_ACTIONS:
            causes.add(TradeGroupStatus.CLOSED)
        elif r.action in _BARE_ACTIONS and r.security_id and net.get(r.security_id) == 0:
            # a bare Buy/Sell that participated in a flattened security acted as a close
            causes.add(TradeGroupStatus.CLOSED)
    return causes


def _norm_underlying(value: str | None) -> str | None:
    """TT underlying-symbol variants -> a comparable root: "/ESM6" and "/ES" both -> "ES..."
    prefixes; comparison is prefix-based within one execution cluster, where a same-instant
    delivery is essentially always the assignment's consequence."""
    if not value:
        return None
    return value.lstrip("/").strip().upper() or None


def _roots_relate(a: str | None, b: str | None) -> bool:
    if not a or not b:
        return False
    return a.startswith(b) or b.startswith(a)


async def _delivers_underlying(store: "LedgerStore", close_rows: list, rest_rows: list) -> bool:
    """True when an assignment/exercise in ``close_rows`` delivered a position now sitting in
    ``rest_rows``. Matched through the securities dimension when the resolver decomposed
    underlyings; falls back to the transactions' own (normalized) underlying symbols --
    TT writes the option's as the dated contract ("/ESM6") and the delivery's as the product
    root ("/ES")."""
    assigned = [
        r for r in close_rows
        if _is_nontrade_close(r)
        and _RD_EVENT_BY_SUBTYPE.get(r.transaction_sub_type)
        in (TradeGroupEventType.ASSIGNMENT, TradeGroupEventType.EXERCISE)
    ]
    deliveries = [r for r in rest_rows if _is_delivery(r)]
    if not assigned or not deliveries:
        return False

    async def sec_underlying(security_id: str | None) -> str | None:
        if not security_id:
            return None
        sec = await store.get_security(security_id)
        return sec.underlying if sec is not None else None

    assigned_sec_unders = {u for r in assigned if (u := await sec_underlying(r.security_id))}
    assigned_txn_unders = {u for r in assigned if (u := _norm_underlying(r.underlying))}
    for r in deliveries:
        delivered = await store.get_security(r.security_id) if r.security_id else None
        if delivered is not None and assigned_sec_unders and (
            delivered.underlying in assigned_sec_unders
            or delivered.security_id in assigned_sec_unders
        ):
            return True
        delivered_under = _norm_underlying(r.underlying) or _norm_underlying(
            delivered.underlying if delivered is not None else None
        )
        if any(_roots_relate(delivered_under, a) for a in assigned_txn_unders):
            return True
    return False


def _same_underlying(close_rows: list, open_rows: list) -> bool:
    close_unders = {r.underlying for r in close_rows if r.underlying}
    open_unders = {r.underlying for r in open_rows if r.underlying}
    return bool(close_unders & open_unders)


async def _apply_exit(
    store: "LedgerStore", group: "_OpenGroup", rows: "list[ActivityRow]", *,
    rolled_to_pk: int | None, delivery_pk: int | None = None,
) -> "_AppliedExit":
    """Attach closing rows to their open group, emit lifecycle events, and flip the group's
    status (+ gross realized_pnl and complete total_fees) once fully offset. ``delivery_pk`` links an
    assignment/exercise event to the group holding the position it delivered (the option's
    underlying future/shares) -- the same continuation edge rolls use."""
    await store.attach_transactions_to_trade_group([r.tt_transaction_id for r in rows], group.pk)
    # Rows this group already holds are NOT re-applied: two overlapping reconcile passes
    # can both route the same closing row (see _OpenGroup.extend_unique), and applying it
    # twice would emit a second exit event and double the realized P&L (a 250/-100 close
    # settling at 50 instead of 150). Nothing new left => the exit already landed; report
    # the current state without rewriting it (re-deriving closed_at from an empty row set
    # would blank the real one).
    already_member = {r.tt_transaction_id for r in group.rows}
    rows = [r for r in rows if r.tt_transaction_id not in already_member]
    if not rows:
        tg = await store.get_trade_group_by_id(group.pk)
        return _AppliedExit(
            group=group, rows=[], fully_closed=_group_fully_closed(group),
            rolled=False, closed_at=tg.closed_at if tg is not None else None,
        )
    group.extend_unique(rows)

    return await _record_exit(store, group, rows, rolled_to_pk=rolled_to_pk, delivery_pk=delivery_pk)


async def _record_exit(
    store: "LedgerStore", group: "_OpenGroup", rows: list, *,
    rolled_to_pk: int | None, delivery_pk: int | None = None,
) -> "_AppliedExit":
    """``rows`` — already attached members of ``group`` — as lifecycle events, then the
    group's status, realized P&L and fees once it is fully closed. On an intent-path group a
    row is an exit by the group's signed net, never its action (``decisions/0069``)."""
    fully_closed = _group_fully_closed(group)
    event_ats = [r.executed_at for r in rows if r.executed_at is not None]
    event_at = max(event_ats) if event_ats else None

    record_trade_exit = _record_intent_exit if group.intent else _record_heuristic_trade_exit
    await record_trade_exit(store, group, rows, event_at=event_at, fully_closed=fully_closed)
    await _record_settlement_events(store, group, rows, event_at=event_at, delivery_pk=delivery_pk)

    if rolled_to_pk is not None:
        await store.add_trade_group_event(
            EventRow(
                trade_group_id=group.pk, event_type=TradeGroupEventType.ROLL.value,
                event_at=event_at, rolled_to_group_id=rolled_to_pk,
            )
        )

    if fully_closed:
        await _stamp_full_close(store, group, closed_at=event_at)

    return _AppliedExit(
        group=group, rows=rows, fully_closed=fully_closed,
        rolled=rolled_to_pk is not None, closed_at=event_at,
    )


async def _record_heuristic_trade_exit(
    store: "LedgerStore", group: "_OpenGroup", rows: list, *, event_at, fully_closed: bool,  # noqa: ANN001
) -> None:
    # every routed-as-close trade row: explicit "* to Close" plus bare futures Buy/Sell
    # settlement identity wins over a stamped action: an action-bearing Receive Deliver
    # expiration belongs in the settlement bucket below, not double-counted as a trade exit
    trade_rows = [
        r for r in rows
        if not _is_nontrade_close(r) and (r.action in _CLOSING_ACTIONS or r.action in _BARE_ACTIONS)
    ]
    if trade_rows:
        event_type = TradeGroupEventType.FULL_EXIT if fully_closed else TradeGroupEventType.PARTIAL_EXIT
        await store.add_trade_group_event(
            EventRow(
                trade_group_id=group.pk, event_type=event_type.value,
                quantity_change=-sum(abs(r.quantity) for r in trade_rows if r.quantity is not None),
                premium_change=sum((_signed_net(r) for r in trade_rows), Decimal("0")),
                event_at=event_at,
            )
        )


async def _record_intent_exit(
    store: "LedgerStore", group: "_OpenGroup", rows: list, *, event_at, fully_closed: bool,  # noqa: ANN001
) -> None:
    """The exit event of an intent-path group's new rows: every non-removal row that moved
    the group's signed net toward zero, by the part that did (a row crossing zero is split
    at zero in quantity, never in cash — its whole value stays on its row)."""
    new_ids = {r.tt_transaction_id for r in rows}
    closing = [
        step
        for steps in walk(group.rows).values()
        for step in steps
        if step.row.tt_transaction_id in new_ids and step.closing > 0 and not is_removal(step.row)
    ]
    if not closing:
        return
    event_type = TradeGroupEventType.FULL_EXIT if fully_closed else TradeGroupEventType.PARTIAL_EXIT
    await store.add_trade_group_event(
        EventRow(
            trade_group_id=group.pk, event_type=event_type.value,
            quantity_change=-sum((step.closing for step in closing), Decimal("0")),
            premium_change=sum((_signed_net(step.row) for step in closing), Decimal("0")),
            event_at=event_at,
        )
    )


async def _record_settlement_events(
    store: "LedgerStore", group: "_OpenGroup", rows: list, *, event_at, delivery_pk: int | None,  # noqa: ANN001
) -> None:
    rd_rows_by_event: dict[TradeGroupEventType, list] = {}
    for r in rows:
        if _is_nontrade_close(r):
            rd_rows_by_event.setdefault(_RD_EVENT_BY_SUBTYPE[r.transaction_sub_type], []).append(r)
    for event_type, rd_rows in rd_rows_by_event.items():
        rd_ats = [r.executed_at for r in rd_rows if r.executed_at is not None]
        links_delivery = (
            delivery_pk is not None
            and event_type in (TradeGroupEventType.ASSIGNMENT, TradeGroupEventType.EXERCISE)
        )
        await store.add_trade_group_event(
            EventRow(
                trade_group_id=group.pk, event_type=event_type.value,
                quantity_change=-_settled_quantity(rd_rows),
                premium_change=sum((_signed_net(r) for r in rd_rows), Decimal("0")),
                event_at=max(rd_ats) if rd_ats else event_at,
                rolled_to_group_id=(delivery_pk if links_delivery else None),
            )
        )


async def _stamp_full_close(store: "LedgerStore", group: "_OpenGroup", *, closed_at) -> None:  # noqa: ANN001
    """Status from the close's causes (``mixed`` when they differ), GROSS realized P&L (fees
    added back; bare-futures legs price-based — see ``_group_realized``) and the lifecycle-
    complete fee total. ``pnl_net`` = realized − fees is the broker's cash (zts-lab §5.6)."""
    causes = _group_close_causes(group)
    status = causes.pop() if len(causes) == 1 else TradeGroupStatus.MIXED
    tg = await store.get_trade_group_by_id(group.pk)
    if tg is None:
        return
    realized = await _group_realized(store, group.rows)
    fees = sum((_row_fees(r) for r in group.rows), Decimal("0"))
    await store.upsert_trade_group(
        replace(tg, status=status.value, closed_at=closed_at, realized_pnl=realized, total_fees=fees)
    )


# ------------------------------------------------------------- the intent path (decisions/0069)


def _group_nets(group: "_OpenGroup") -> dict[str, Decimal]:
    """The group's net per security: plain Σ q(t) on the intent path, the clamped walk else."""
    return signed_open(group.rows) if group.intent else _net_quantities(group.rows)


def _plain_fully_closed(rows: list) -> bool:
    """Every security the rows traded nets to zero by plain Σ q(t), and something opened."""
    steps = walk(rows)
    if not steps:
        return False
    opened = any(step.opening > 0 for sec in steps.values() for step in sec)
    return opened and all((sec[-1].after if sec else 0) == 0 for sec in steps.values())


def _group_fully_closed(group: "_OpenGroup") -> bool:
    return _plain_fully_closed(group.rows) if group.intent else _fully_closed(group.rows)


def _plain_close_causes(rows: list) -> "set[TradeGroupStatus]":
    """Causes of a close by the net: a removal row that moved the net toward zero names its
    settlement; any other row that did is a trade close (``closed``)."""
    causes: set[TradeGroupStatus] = set()
    for sec in walk(rows).values():
        for step in sec:
            if step.closing <= 0:
                continue
            sub_type = (step.row.transaction_sub_type or "").strip()
            if is_removal(step.row) and sub_type in _RD_EVENT_BY_SUBTYPE:
                causes.add(_STATUS_BY_EVENT[_RD_EVENT_BY_SUBTYPE[sub_type]])
            else:
                causes.add(TradeGroupStatus.CLOSED)
    return causes or {TradeGroupStatus.CLOSED}


def _group_close_causes(group: "_OpenGroup") -> "set[TradeGroupStatus]":
    if group.intent:
        return _plain_close_causes(group.rows)
    causes = _close_causes(group.rows)
    return causes or {TradeGroupStatus.CLOSED}


async def _apply_intent_fills(
    store: "LedgerStore", open_groups: "list[_OpenGroup]", group: "_OpenGroup", rows: list,
) -> None:
    """A registered order's rows on its intent-path group (``decisions/0069``): every row is
    the group's member, and opens or closes by the group's own signed net — never its action.
    A row that crosses zero closes as far as zero and opens the rest. A registered fill on a
    group that is no longer open reopens it (``reopened``, which the checks report)."""
    members = {r.tt_transaction_id for r in group.rows}
    rows = [r for r in rows if r.tt_transaction_id not in members]
    if not rows:
        return
    await store.attach_transactions_to_trade_group([r.tt_transaction_id for r in rows], group.pk)
    group.extend_unique(rows)

    fully_closed = _group_fully_closed(group)
    event_ats = [r.executed_at for r in rows if r.executed_at is not None]
    event_at = max(event_ats) if event_ats else None

    tg = await store.get_trade_group_by_id(group.pk)
    if tg is not None and tg.status != TradeGroupStatus.OPEN.value and not fully_closed:
        await store.upsert_trade_group(replace(tg, status=TradeGroupStatus.OPEN.value, closed_at=None, realized_pnl=None))
        await store.add_trade_group_event(
            EventRow(
                trade_group_id=group.pk, event_type=TradeGroupEventType.REOPENED.value,
                event_at=event_at, notes=f"registered fill on a {tg.status} group",
            )
        )
        logger.warning("reopened trade group %d (was %s) by a registered fill", group.pk, tg.status)

    # Every batch: the fields are a function of the member set (``compute_group_fields``).
    await _refresh_group_financials(store, group)

    await _record_intent_exit(store, group, rows, event_at=event_at, fully_closed=fully_closed)
    if fully_closed:
        await _stamp_full_close(store, group, closed_at=event_at)
        if group in open_groups:
            open_groups.remove(group)


async def _link_cross_cluster_rolls(
    store: "LedgerStore", exits: "list[_AppliedExit]", created: "list[_CreatedGroup]",
) -> None:
    """A close-cluster and an open-cluster within ``_ROLL_TOLERANCE`` (same underlying, same
    option type, same quantity) are a roll legged in as two orders — link them."""
    for ex in exits:
        if ex.rolled or ex.closed_at is None:
            continue
        for cg in created:
            open_ats = [r.executed_at for r in cg.rows if r.executed_at is not None]
            if not open_ats:
                continue
            opened_at = min(open_ats)
            if not (timedelta(0) <= opened_at - ex.closed_at <= _ROLL_TOLERANCE):
                continue
            if not _same_underlying(ex.rows, cg.rows):
                continue
            if _max_quantity(ex.rows) != _max_quantity(cg.rows):
                continue
            if not await _same_option_types(store, ex.rows, cg.rows):
                continue
            await store.add_trade_group_event(
                EventRow(
                    trade_group_id=ex.group.pk, event_type=TradeGroupEventType.ROLL.value,
                    event_at=opened_at, rolled_to_group_id=cg.pk,
                )
            )
            ex.rolled = True
            break


def _max_quantity(rows: list) -> Decimal:
    return max((abs(r.quantity) for r in rows if r.quantity is not None), default=Decimal("0"))


async def _same_option_types(store: "LedgerStore", a_rows: list, b_rows: list) -> bool:
    async def types(rows: list) -> set:
        out = set()
        for r in rows:
            if r.security_id is None:
                continue
            sec = await store.get_security(r.security_id)
            if sec is not None and sec.option_type is not None:
                out.add(sec.option_type)
        return out

    a_types, b_types = await types(a_rows), await types(b_rows)
    # non-options (empty sets) match, mirroring the host heuristic's leniency
    return a_types == b_types if (a_types and b_types) else True


def _plain_peaks(rows: list) -> dict[str, Decimal]:
    """Peak |Σ q(t)| per security over the walk — the intent path's held size."""
    return {
        sid: max((abs(step.after) for step in steps), default=Decimal("0"))
        for sid, steps in walk(rows).items()
    }


def _opening_rows(rows: list) -> list:
    """The rows with an opening part (they moved the walk's holding away from zero)."""
    return [step.row for steps in walk(rows).values() for step in steps if step.opening > 0]


async def compute_group_fields(store: "LedgerStore", cluster: "list[ActivityRow]", *, plain: bool = False) -> dict:
    """A cluster of transactions -> the TradeGroupRow fields derivable purely from them
    (underlying, security_id, strategy_type, leg_count, total_premium, total_fees, quantity,
    executed_at). Shared between reconcile's group-creation and remap's regroup recompute —
    both need to (re)derive a group's financials/classification from its member transactions.

    Legs are ONE PER SECURITY at the group's peak exposure (``_peak_exposures``), never one
    per row: per-row legs misclassified every recompute of a group holding closes (open +
    close read as a two-leg spread), scale-ins (1 + 3 read as a ratio), and partial fills.
    """
    distinct_security_ids = list(dict.fromkeys(row.security_id for row in cluster if row.security_id))
    securities = {}
    for security_id in distinct_security_ids:
        sec = await store.get_security(security_id)
        if sec is not None:
            securities[security_id] = sec

    peaks = _plain_peaks(cluster) if plain else _peak_exposures(cluster)

    def _fallback_quantity(security_id: str) -> Decimal:
        row_qtys = [abs(r.quantity) for r in cluster if r.security_id == security_id and r.quantity is not None]
        return max(row_qtys) if row_qtys else Decimal("0")

    legs = [
        LegInfo(
            product_type=securities[security_id].product_type,
            option_type=securities[security_id].option_type,
            expiry=securities[security_id].expiry,
            strike=securities[security_id].strike,
            quantity=peaks.get(security_id) or _fallback_quantity(security_id),
        )
        for security_id in distinct_security_ids
        if security_id in securities
    ]

    underlying = next((row.underlying for row in cluster if row.underlying), None)
    # The intent path's premium and fees are its OPENING rows' (each row whole — no cash
    # split), a function of the member set alone, so the same facts in any arrival order give
    # the same group (I2); the full close stamps the lifecycle's fees over every member.
    priced = _opening_rows(cluster) if plain else cluster
    total_premium = sum((_signed_net(row) for row in priced if row.net_value is not None), Decimal("0"))
    total_fees = sum((_row_fees(row) for row in priced), Decimal("0"))
    # the size the group actually held, not the largest single fill
    quantity = max(peaks.values()) if peaks else (
        max((abs(r.quantity) for r in cluster if r.quantity is not None), default=None)
    )
    executed_ats = [row.executed_at for row in cluster if row.executed_at is not None]
    executed_at = min(executed_ats) if executed_ats else None

    return {
        "underlying": underlying,
        "security_id": (distinct_security_ids[0] if len(distinct_security_ids) == 1 else None),
        "strategy_type": detect_strategy_type(legs),
        "leg_count": max(len(distinct_security_ids), 1),
        "total_premium": total_premium,
        "total_fees": total_fees,
        "quantity": quantity,
        "executed_at": executed_at,
    }


async def _create_trade_group(store: "LedgerStore", account: str, cluster: "list[ActivityRow]") -> int:
    fields = await compute_group_fields(store, cluster)
    total_premium, quantity, executed_at = fields["total_premium"], fields["quantity"], fields["executed_at"]

    group_pk = await store.upsert_trade_group(
        TradeGroupRow(
            group_id=str(uuid.uuid4()), account=account, origin=Origin.BROKER,
            review_status=ReviewStatus.NEEDS_REVIEW, status=TradeGroupStatus.OPEN.value,
            **fields,
        )
    )

    await store.attach_transactions_to_trade_group([row.tt_transaction_id for row in cluster], group_pk)

    tt_order_ids = list(dict.fromkeys(row.tt_order_id for row in cluster if row.tt_order_id))
    primary_order_pk = None
    if tt_order_ids:
        orders_to_update = []
        for tt_order_id in tt_order_ids:
            existing_order = await store.get_order(tt_order_id)
            if existing_order is not None:
                orders_to_update.append(replace(existing_order, trade_group_id=group_pk))
        if orders_to_update:
            order_pks = await store.upsert_orders(orders_to_update)
            primary_order_pk = order_pks[0]

    await store.add_trade_group_event(
        EventRow(
            trade_group_id=group_pk, event_type=TradeGroupEventType.ENTRY.value,
            quantity_change=(quantity or Decimal("0")), premium_change=total_premium,
            event_at=executed_at, order_id=primary_order_pk,
        )
    )
    return group_pk


@dataclass
class LegInfo:
    """The decomposed-security detail ``detect_strategy_type`` classifies on — one per group leg."""

    product_type: str
    option_type: str | None
    expiry: date | None
    strike: Decimal | None
    quantity: Decimal


def detect_strategy_type(legs: list[LegInfo]) -> str:
    """Classify legs into a StrategyType value.

    Best-effort pattern matching on the canonical shapes (docs/schema.md's StrategyType enum),
    NOT exhaustive derivative-strategy detection — it doesn't weigh buy/sell bias, so anything
    that doesn't clearly match a canonical shape (e.g. a broken-wing butterfly, an unusual
    custom ratio) falls through to ``custom`` rather than risk a wrong specific label.
    """
    if not legs:
        return StrategyType.CUSTOM.value
    if len(legs) == 1:
        return StrategyType.FUTURE.value if legs[0].product_type == "F" else StrategyType.SINGLE.value

    option_legs = [leg for leg in legs if leg.product_type in _OPTION_PRODUCT_TYPES]
    other_legs = [leg for leg in legs if leg.product_type not in _OPTION_PRODUCT_TYPES]

    if other_legs and option_legs:
        if len(other_legs) == 1 and len(option_legs) == 2 and _same({leg.expiry for leg in option_legs}) \
                and {leg.option_type for leg in option_legs} == {"P", "C"}:
            return StrategyType.COLLAR.value
        if len(other_legs) == 1 and len(option_legs) == 1:
            return StrategyType.COVERED.value
        return StrategyType.CUSTOM.value

    if not option_legs:
        if all(leg.product_type == "F" for leg in legs):
            return StrategyType.FUTURE_SPREAD.value
        return StrategyType.CUSTOM.value

    if len(option_legs) == 2:
        return _classify_two_leg(*option_legs)
    if len(option_legs) == 3:
        return _classify_three_leg(option_legs)
    if len(option_legs) == 4:
        return _classify_four_leg(option_legs)
    return StrategyType.CUSTOM.value


def _same(values: set) -> bool:  # noqa: ANN001
    return len(values) == 1


def _classify_two_leg(a: LegInfo, b: LegInfo) -> str:
    same_expiry = a.expiry == b.expiry
    same_strike = a.strike == b.strike
    same_type = a.option_type == b.option_type

    if same_expiry and same_type and a.quantity != b.quantity:
        return StrategyType.RATIO.value
    if same_expiry and same_strike and not same_type:
        return StrategyType.STRADDLE.value
    if same_expiry and not same_strike and not same_type:
        return StrategyType.STRANGLE.value
    if same_expiry and same_type and not same_strike:
        return StrategyType.VERTICAL.value
    if not same_expiry and same_strike and same_type:
        return StrategyType.CALENDAR.value
    if not same_expiry and not same_strike and same_type:
        return StrategyType.DIAGONAL.value
    return StrategyType.CUSTOM.value


def _classify_three_leg(legs: list[LegInfo]) -> str:
    if _same({leg.expiry for leg in legs}) and _same({leg.option_type for leg in legs}):
        return StrategyType.BUTTERFLY.value
    return StrategyType.CUSTOM.value


def _classify_four_leg(legs: list[LegInfo]) -> str:
    if not _same({leg.expiry for leg in legs}):
        return StrategyType.CUSTOM.value
    types = [leg.option_type for leg in legs]
    strikes = [leg.strike for leg in legs]
    if types.count("P") == 2 and types.count("C") == 2:
        return StrategyType.IRON_CONDOR.value if len(set(strikes)) == 4 else StrategyType.IRON_BUTTERFLY.value
    if _same(set(types)):  # all calls or all puts, 4 distinct strikes
        return StrategyType.CONDOR.value
    return StrategyType.CUSTOM.value
