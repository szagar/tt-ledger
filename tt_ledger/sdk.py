"""``LedgerClient`` — the in-process Python API (docs/api.md).

The canonical entry point. Accepts nicknames + security_id only (Rule 1/Rule 2). The HTTP
server (tt_ledger.api) and CLI (tt_ledger.cli) are thin wrappers over this.
"""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING

from .enums import Ingest, Origin, ReviewStatus, TradeGroupEventType
from .identity import PassthroughResolver
from .ingest.pull import sync_all
from .ingest.push import StreamConsumer
from .ingest.reconcile import (
    find_misattributed_open_groups,
    find_orphan_settlement_groups,
    reconcile,
    recompute_futures_group_pnl,
)
from .ingest.remap import (
    dismiss_trade_group,
    mark_trade_group_unfilled,
    link_order_to_group,
    regroup_transactions,
    remap_trade_group,
)
from .ingest.replay import rebuild_positions_from_transactions
from .repositories import SecurityRepository, apply_fill_event, ensure_account
from .rows import (
    ActivityFilter,
    EventRow,
    LegRow,
    OrderDetail,
    OrderFilter,
    OrderRow,
    OrderTxnRow,
    SyncResult,
    TradeFilter,
    TradeGroupRow,
    TransactionQuery,
    trade_group_to_row,
)
from .signed import q_by_transaction as _q_by_transaction
from .signed import signed_open_by_group as _signed_open_by_group
from .signed import walk_key as _walk_key
from .store import make_store

if TYPE_CHECKING:
    from typing import Callable

    from collections.abc import Iterable, Mapping

    from .checks import CheckResult
    from .identity import AccountMapper, SecurityResolver
    from .ingest.broker import BalanceMessage, BrokerClient, BrokerTransaction
    from .ingest.reconcile import SettlementPriceResolver
    from .ingest.push import MessageSource
    from .rows import (
        ActivityRow,
        BalanceSnapshotRow,
        ClosedPositionRow,
        FillEvent,
        OpenGroupLegRow,
        OrderInput,
        PnlCrosscheckRow,
        PositionRow,
        SecurityRow,
        TradeRow,
        TransactionBandPage,
        TransactionDetailRow,
    )
    from .store import LedgerStore


class LedgerClient:
    def __init__(
        self,
        store: "LedgerStore",
        *,
        accounts: "AccountMapper",
        resolver: "SecurityResolver | None" = None,
        client: "BrokerClient | None" = None,
        settlement_price: "SettlementPriceResolver | None" = None,
    ) -> None:
        self._store = store
        self._accounts = accounts
        # Optional async (security_id, expiry) -> underlying settlement price,
        # used by lapse synthesis to settle expired option lots at intrinsic.
        # Without it, option lapse synthesis refuses rather than fabricating
        # zero-value settlements (see ingest.reconcile).
        self._settlement_price = settlement_price
        # Injectable symbology. Default: canonical security_id == the raw vendor symbol.
        self._resolver: SecurityResolver = resolver or PassthroughResolver()
        # No default: required only by sync(); every other method works without one. Pass
        # ingest.tastytrade_client.TastyTradeClient (the real REST client, [tastytrade] extra)
        # or MockTastyTradeClient for tests.
        self._client = client
        self._ensured_accounts: set[str] = set()

    @classmethod
    def open(
        cls,
        url: str = "sqlite+aiosqlite:///ledger.db",
        *,
        accounts: "AccountMapper",
        resolver: "SecurityResolver | None" = None,
        client: "BrokerClient | None" = None,
        settlement_price: "SettlementPriceResolver | None" = None,
        pool_size: int | None = None,
        max_overflow: int | None = None,
        pool_timeout: int | None = None,
    ) -> "LedgerClient":
        """Open a ledger on ``url`` (SQLite default, Postgres opt-in).

        ``resolver`` translates broker symbols to your canonical ``security_id``; if omitted,
        the vendor symbol is used as the canonical id (PassthroughResolver). ``client`` is the
        broker connection ``sync()`` pulls from; omit it if you only need the read/remap surface.
        ``pool_size``/``max_overflow``/``pool_timeout`` bound the store's connection pool —
        set them when many clients share one server (see ``SqlLedgerStore``).
        """
        return cls(
            make_store(
                url, pool_size=pool_size, max_overflow=max_overflow, pool_timeout=pool_timeout
            ),
            accounts=accounts,
            resolver=resolver,
            client=client,
            settlement_price=settlement_price,
        )

    # --- capture ---

    async def sync(self, account: str, since: date | None = None) -> "SyncResult":
        """Pull (orders + transactions + positions) then reconcile."""
        if self._client is None:
            raise RuntimeError(
                "LedgerClient.sync() requires a broker client -- pass client=<BrokerClient> to "
                "LedgerClient.open()/__init__ (a real TastyTrade REST client, or "
                "MockTastyTradeClient for testing)."
            )
        await ensure_account(self._store, self._accounts, account, self._ensured_accounts)
        return await sync_all(
            self._store, account, client=self._client, accounts=self._accounts,
            resolver=self._resolver, since=since,
            settlement_price=self._settlement_price,
        )

    async def record_order(self, order: "OrderInput") -> "OrderRow":
        """Record an order at submission (oms_submit path). Pass ``tt_order_id`` when the broker's
        submit response already supplied it (the pull/push paths then enrich this row instead of
        creating a broker-origin duplicate); pass ``trade_group`` (from ``open_trade_group``) to
        pre-attribute the order -- reconcile attaches its transactions to that group instead of
        clustering them into a new needs-review one. ``order.legs`` (optional) writes
        ``order_legs`` immediately -- a resting (working) order then carries its structure from
        the first read instead of waiting for pull-path backfill; the pull path later enriches
        the same (order_id, leg_index) rows with fill data."""
        await ensure_account(self._store, self._accounts, order.account, self._ensured_accounts)
        trade_group_id = None
        if order.trade_group is not None:
            trade_group_id = await self._store.get_trade_group_id(order.trade_group)
            if trade_group_id is None:
                raise ValueError(f"unknown trade_group {order.trade_group!r} -- open_trade_group() first")
        row = OrderRow(
            tt_order_id=order.tt_order_id, account=order.account, origin=Origin.ZTS, ingest=Ingest.OMS_SUBMIT,
            oms_order_id=order.oms_order_id, client_order_id=order.client_order_id,
            security_id=order.security_id, underlying=order.underlying,
            order_type=order.order_type, time_in_force=order.time_in_force,
            price=order.price, price_effect=order.price_effect,
            is_complex=order.is_complex, complex_order_type=order.complex_order_type,
            signal_id=order.signal_id, trace_id=order.trace_id, strategy_id=order.strategy_id,
            trade_group_id=trade_group_id,
            market_context_id=order.market_context_id, received_at=datetime.now(UTC),
        )
        order_ids = await self._store.upsert_orders([row])
        if order.legs:
            securities = SecurityRepository(self._store)
            seen_security_ids: set[str] = set()
            leg_rows: list[LegRow] = []
            for leg_index, leg in enumerate(order.legs):
                resolved = self._resolver.resolve(leg.symbol, leg.instrument_type)
                if resolved.security_id not in seen_security_ids:
                    await securities.upsert(resolved, tt_symbol=leg.symbol)
                    seen_security_ids.add(resolved.security_id)
                leg_rows.append(
                    LegRow(
                        order_id=order_ids[0], leg_index=leg_index,
                        security_id=resolved.security_id,
                        action=leg.action, quantity=leg.quantity,
                        remaining_quantity=leg.quantity, price=leg.price,
                    )
                )
            await self._store.upsert_legs(leg_rows)
        return row

    async def open_trade_group(
        self,
        account: str,
        *,
        strategy_type: str | None = None,
        underlying: str | None = None,
        security_id: str | None = None,
        quantity: "Decimal | None" = None,
        total_premium: "Decimal | None" = None,
        max_profit: "Decimal | None" = None,
        max_loss: "Decimal | None" = None,
        initial_risk: "Decimal | None" = None,
        profit_target: str | None = None,
        stop_loss: str | None = None,
        exit_strategy: str | None = None,
        structure: dict | None = None,
        strategy_id: int | None = None,
        bot: str | None = None,
        signal: str | None = None,
        reviewed_by: str | None = None,
    ) -> "TradeRow":
        """Open a trade_group at submit time -- the moment strategy intent (bot, signal,
        strategy type, planned risk) exists. The group is ``origin=zts``, ``confirmed``, and
        ``manually_attributed`` (intent beats reconcile's clustering heuristics); pass its
        ``group_id`` to ``record_order(trade_group=...)`` so fills attach to it. Financials
        (premium/fees/quantity) are refined from actual fills by reconcile. ``structure`` is
        an opaque host-written descriptor of the traded structure (legs/strikes/expiry/...);
        the ledger stores it verbatim and never derives from or mutates it. ``initial_risk``
        is the planned 1R in dollars (where the host intends to stop — may be tighter than
        the structural ``max_loss``); it is frozen here and never recomputed."""
        await ensure_account(self._store, self._accounts, account, self._ensured_accounts)
        now = datetime.now(UTC)
        row = TradeGroupRow(
            group_id=str(uuid.uuid4()), account=account, origin=Origin.ZTS,
            review_status=ReviewStatus.CONFIRMED, manually_attributed=True,
            reviewed_at=now, reviewed_by=reviewed_by,
            underlying=underlying, security_id=security_id, strategy_type=strategy_type,
            total_premium=total_premium, quantity=quantity,
            max_profit=max_profit, max_loss=max_loss, initial_risk=initial_risk,
            profit_target=profit_target, stop_loss=stop_loss, exit_strategy=exit_strategy,
            structure=structure,
            strategy_id=strategy_id, bot_name=bot, signal_id=signal,
            executed_at=now,
        )
        group_pk = await self._store.upsert_trade_group(row)
        await self._store.add_trade_group_event(
            EventRow(
                trade_group_id=group_pk, event_type=TradeGroupEventType.ENTRY.value,
                quantity_change=quantity or Decimal("0"), premium_change=total_premium or Decimal("0"),
                event_at=now,
            )
        )
        return trade_group_to_row(row)

    async def import_transactions(
        self,
        account: str,
        txns: "list[BrokerTransaction]",
        *,
        source_system: str = "synthetic",
        reconcile_after: bool = True,
        rebuild_after: bool = False,
    ) -> "SyncResult":
        """Inject host-generated transactions — e.g. a paper account's synthetic settlements
        (expiration / cash-settled exercise), which have no broker feed behind them.

        Idempotent on each record's ``id`` (-> ``tt_transaction_id``): give synthetic records a
        stable deterministic id (e.g. ``paper-exp-<security>-<date>``) so re-imports are no-ops.
        ``reconcile_after`` (default) immediately routes the new rows — an expiration row lands
        on its open trade_group with the proper lifecycle event/status via the normal reconcile
        machinery.

        ``rebuild_after`` also rebuilds ``positions``/``closed_positions`` for every security this
        call wrote a transaction in, the settlements its reconcile synthesizes for OTHER, expired
        contracts included, and for no others: the caller names nothing, and the time does not
        grow with the account's other securities. One result covers all of it: a failed reconcile
        or rebuild is in ``errors``, and the same call again rebuilds the rows it was given. A
        settlement synthesized by the failed call is not synthesized twice, so its security waits
        for a whole ``rebuild_positions``; ``check`` (I7) reports it."""
        from .repositories import TransactionRepository

        await ensure_account(self._store, self._accounts, account, self._ensured_accounts)
        result = SyncResult()
        written: set[str] = set()
        result.transactions = await TransactionRepository(self._store, resolver=self._resolver).upsert(
            txns, account=account, source_system=source_system, written=written,
        )
        if reconcile_after:
            rec = await reconcile(
                self._store, account, settlement_price=self._settlement_price, written=written,
            )
            result.trade_groups = rec.trade_groups
            result.errors.extend(rec.errors)
        if rebuild_after:
            rebuilt = await rebuild_positions_from_transactions(self._store, account, security_ids=written)
            result.positions = rebuilt.positions
            result.errors.extend(rebuilt.errors)
        return result

    async def apply_fill(self, evt: "FillEvent") -> None:
        """A fill/status update from the push (stream) path. Enriches an existing order by
        ``tt_order_id`` only -- a fill for an unknown order is a no-op (docs/ingestion.md:
        sync_orders, not the stream, is authoritative for order structure)."""
        await apply_fill_event(self._store, evt)

    def stream_consumer(
        self,
        source: "MessageSource",
        *,
        on_balance: "Callable[[BalanceMessage], None] | None" = None,
        persist_balances: bool = True,
        balance_min_interval_seconds: float = 60.0,
    ) -> "StreamConsumer":
        """A ``StreamConsumer`` bound to this ledger's store/accounts/resolver, consuming an
        already-built transport (``TastyTradeMessageSource`` for the real account-streamer,
        ``RedisMessageSource`` for a host platform's pub/sub, ``MockMessageSource`` for tests).
        ``LedgerClient`` stays transport-agnostic -- it never reads accounts.toml credentials
        itself, same as ``sync()`` takes an already-built ``BrokerClient`` rather than
        constructing one. Balance messages are persisted to ``balance_snapshots`` (throttled per
        ``balance_min_interval_seconds``; NLV changes always persist) unless
        ``persist_balances=False``."""
        return StreamConsumer(
            self._store, source, accounts=self._accounts, resolver=self._resolver,
            on_balance=on_balance, persist_balances=persist_balances,
            balance_min_interval_seconds=balance_min_interval_seconds,
        )

    # --- read (consolidated views) ---

    async def orders(self, **f) -> "list[OrderRow]":
        if "origin" in f and isinstance(f["origin"], str):
            f["origin"] = Origin(f["origin"])
        return await self._store.query_orders(OrderFilter(**f))

    async def unlinked_orders(self, account: str | None = None, **f) -> "list[OrderDetail]":
        """Orders with no ``trade_group_id`` (the manual-attribution queue — typically
        broker-entered orders), with legs + fills for display and candidate ranking."""
        return await self.order_details(account=account, unlinked=True, **f)

    async def order_details(self, **f) -> "list[OrderDetail]":
        """Filtered orders WITH legs + fills — the display-shaped read (``orders()`` is the
        flat-row twin). Same ``OrderFilter`` fields as keywords."""
        if "origin" in f and isinstance(f["origin"], str):
            f["origin"] = Origin(f["origin"])
        pairs = await self._store.query_orders_with_ids(OrderFilter(**f))
        order_ids = [pk for pk, _ in pairs]
        legs = await self._store.get_legs_for_orders(order_ids)
        fills = await self._store.get_fills_for_orders(order_ids)
        legs_by_order: dict[int, list] = {}
        for leg in legs:
            legs_by_order.setdefault(leg.order_id, []).append(leg)
        fills_by_order: dict[int, list] = {}
        for fill in fills:
            if fill.order_id is not None:
                fills_by_order.setdefault(fill.order_id, []).append(fill)
        return [
            OrderDetail(
                order_pk=pk, order=row,
                legs=legs_by_order.get(pk, []), fills=fills_by_order.get(pk, []),
            )
            for pk, row in pairs
        ]

    async def trades(self, **f) -> "list[TradeRow]":
        if "origin" in f and isinstance(f["origin"], str):
            f["origin"] = Origin(f["origin"])
        if "review_status" in f and isinstance(f["review_status"], str):
            f["review_status"] = ReviewStatus(f["review_status"])
        return await self._store.unified_trades(TradeFilter(**f))

    async def trade(self, group_id: str) -> "TradeRow | None":
        tg = await self._store.get_trade_group(group_id)
        return trade_group_to_row(tg) if tg is not None else None

    async def account_activity(self, account: str, **f) -> "list[ActivityRow]":
        return await self._store.account_activity(ActivityFilter(account=account, **f))

    async def trade_detail(self, group_id: str) -> "tuple[list[OrderRow], list[ActivityRow]]":
        """A trade's orders + transactions (docs/api.md's ``GET /trades/{group_id}`` detail view).
        Legs/fills/events aren't included -- no query-by-order/query-by-group method exists for
        those yet; this covers what's readily available without inventing more store surface."""
        pk = await self._store.get_trade_group_id(group_id)
        tg = await self._store.get_trade_group(group_id)
        if pk is None or tg is None:
            return [], []
        orders = await self._store.query_orders(OrderFilter(trade_group_id=pk))
        activity = await self._store.account_activity(ActivityFilter(account=tg.account))
        transactions = [row for row in activity if row.trade_group_id == pk]
        return orders, transactions

    async def trade_structure(self, group_id: str) -> "list[OrderDetail]":
        """A trade's orders with their legs + fills — the drill-down read path host UIs render
        (each ``OrderDetail.fills`` entry's ``order_leg_id`` matches a leg's ``id``). Empty for a
        group whose orders arrived without leg detail (e.g. intent-recorded paper orders — their
        activity lives in ``trade_detail()``'s transactions instead)."""
        pk = await self._store.get_trade_group_id(group_id)
        if pk is None:
            return []
        orders = await self._store.get_group_orders_with_ids(pk)
        order_ids = [order_pk for order_pk, _ in orders]
        legs = await self._store.get_legs_for_orders(order_ids)
        fills = await self._store.get_fills_for_orders(order_ids)
        legs_by_order: dict[int, list] = {}
        for leg in legs:
            legs_by_order.setdefault(leg.order_id, []).append(leg)
        fills_by_order: dict[int, list] = {}
        for fill in fills:
            if fill.order_id is not None:
                fills_by_order.setdefault(fill.order_id, []).append(fill)
        return [
            OrderDetail(
                order_pk=order_pk, order=order,
                legs=legs_by_order.get(order_pk, []), fills=fills_by_order.get(order_pk, []),
            )
            for order_pk, order in orders
        ]

    async def transactions(self, **f) -> "tuple[list[TransactionDetailRow], int]":
        """Paged transactions, newest first: ``(rows, total_matching)``. Filters are
        ``TransactionQuery`` fields (account/accounts/start/end/underlying/transaction_type/
        trade_group_id/limit/offset)."""
        return await self._store.query_transactions(TransactionQuery(**f))

    async def transaction_bands(self, **f) -> "TransactionBandPage":
        """Transactions paged in BAND units — a band being a trade group (all of its
        transactions) or an unattributed row on its own. Same filters as
        ``transactions``, except ``limit``/``offset`` count bands, so a group is never
        split across a page boundary. For hosts that render transactions grouped by
        trade group: row-unit paging truncates the last group on every page and its
        per-group totals are then wrong."""
        return await self._store.query_transaction_bands(TransactionQuery(**f))

    async def transaction_value_total(self, account: str) -> "Decimal":
        """Signed sum of ``value`` across the account's entire transaction history.

        The paper-balance primitive: a paper account's cash balance is exactly this
        total, since every paper cash flow (fills, settlements, and the synthetic
        ``Money Movement`` seed/reset adjustments) is a transaction row. Usable for
        live accounts too, but broker fee/interest rows make it an approximation
        there — live balances come from ``balance_snapshots``."""
        return await self._store.transaction_value_total(account)

    async def open_position_groups(self, account: str | None = None) -> "dict[tuple[str, str], int]":
        """``(account, security_id) -> trade_group_id`` over OPEN groups' member transactions —
        the join host position views stamp onto live position rows. A security claimed by more
        than one open group resolves to the most recently created one (highest pk)."""
        mapping: dict[tuple[str, str], int] = {}
        for acct, security_id, group_pk in await self._store.get_open_position_groups(account):
            key = (acct, security_id)
            if group_pk > mapping.get(key, -1):
                mapping[key] = group_pk
        return mapping

    async def open_position_shares(
        self, account: str | None = None
    ) -> "dict[tuple[str, str], list[OpenGroupLegRow]]":
        """``(account, security_id) -> [each open group's own stake]``, newest group last.

        The attribution-aware sibling of ``open_position_groups``. That one answers "which
        ONE group owns this contract" — necessarily lossy, because the broker aggregates
        every lot of a contract into a single ``positions`` row, so two open groups holding
        the same strike (A/B arms of one strategy, laddered entries) collapse and the older
        one silently shows nothing. This returns the FULL claim list instead: each group's
        own net-open quantity and its own opening VWAP, replayed from that group's own
        transactions.

        Consumers split a pooled position row across the returned shares to get per-group
        quantity, cost basis, and unrealized P&L against the (correctly shared) live mark.
        Only shares with ``net_open > 0`` are returned — a group that has closed its side of
        a shared strike no longer claims it (``net_open`` is a magnitude, so this filter
        keeps short claims; reconcile against the broker with ``signed_net_open``, since
        claiming groups may hold the same contract in OPPOSITE directions).
        """
        shares: dict[tuple[str, str], list[OpenGroupLegRow]] = {}
        for leg in await self._store.open_group_legs(account):
            if leg.net_open <= 0:
                continue
            shares.setdefault((leg.account, leg.security_id), []).append(leg)
        for claims in shares.values():
            claims.sort(key=lambda leg: leg.trade_group_id)
        return shares

    async def net_open_by_group(self, trade_group_ids: list[int]) -> "dict[int, dict[str, int]]":
        """``trade_group_id -> {security_id: net_open}`` for the given groups, where
        ``net_open = Σ(opening qty) − Σ(closing qty)`` per leg from that group's OWN
        transactions.

        The per-group fill-confirmation read: a leg is still open for a group iff its
        net here is ``> 0``. Because it is scoped to the group's own transactions,
        strikes shared across sibling groups never collapse (the account-wide
        position view can't distinguish them). Batched — the whole set is one
        indexed ``GROUP BY`` round-trip, not one query per group.

        Settlement events that REMOVE the contract — expiration, assignment, exercise,
        and their cash-settled forms (``rows.POSITION_REMOVING_SUB_TYPES``) — net as
        closes, counted once per leg. They must, because whether such a row carries an
        ``action`` is the broker's choice: TastyTrade sends ``Expiration`` both with a
        ``* to Close`` action and without, so keying on ``action`` alone netted some
        expirations and not others and left settled legs reading open indefinitely.
        Corporate actions that only RESHAPE a position (splits, symbol changes, special
        dividends) still contribute 0. Groups with no transactions are absent from the
        result (``.get(pk)`` is ``None``)."""
        return await self._store.net_open_by_group(trade_group_ids)

    async def signed_open_by_group(self, trade_group_ids: list[int]) -> "dict[int, dict[str, int]]":
        """``trade_group_id -> {security_id: Σ q(t)}`` — each group's signed open quantity per
        security from its OWN transactions, long + and short − (zts-lab ``ORDERS.md`` §5.5's
        q(t) and walk, §5.6). Every security the group traded is present, zero included;
        groups with no transactions are absent. Never read from the action's open/close
        label (``decisions/0034`` item 5)."""
        rows = await self._store.group_member_transactions(trade_group_ids=trade_group_ids)
        return {
            pk: {sid: int(net) for sid, net in nets.items()}
            for pk, nets in _signed_open_by_group(rows).items()
        }

    async def group_positions(self, account: str) -> "dict[int, dict[str, int]]":
        """``signed_open_by_group``'s map for every OPEN group of ``account``."""
        rows = await self._store.group_member_transactions(account=account, open_only=True)
        return {
            pk: {sid: int(net) for sid, net in nets.items()}
            for pk, nets in _signed_open_by_group(rows).items()
        }

    async def order_transactions(self, tt_order_ids: list[str]) -> "dict[str, list[OrderTxnRow]]":
        """``tt_order_id -> [its transactions]``, each with its action, its signed quantity and
        the public ``group_id`` it lies in — what zts-live's I6 and I8 join to the order event
        log (§5.6). Orders with no transaction are absent."""
        rows = await self._store.get_transactions_for_orders(tt_order_ids)
        group_ids: dict[int, str | None] = {}
        for pk in {r.trade_group_id for r in rows if r.trade_group_id is not None}:
            tg = await self._store.get_trade_group_by_id(pk)
            group_ids[pk] = tg.group_id if tg is not None else None
        by_order: dict[str, list] = {}
        for r in rows:
            by_order.setdefault(r.tt_order_id, []).append(r)
        out: dict[str, list[OrderTxnRow]] = {}
        for tt_order_id, order_rows in by_order.items():
            q = _q_by_transaction(order_rows)
            out[tt_order_id] = [
                OrderTxnRow(
                    tt_transaction_id=r.tt_transaction_id, tt_order_id=r.tt_order_id, account=r.account,
                    security_id=r.security_id, transaction_type=r.transaction_type,
                    transaction_sub_type=r.transaction_sub_type, action=r.action, quantity=r.quantity,
                    q=q.get(r.tt_transaction_id, Decimal(0)),
                    group_id=group_ids.get(r.trade_group_id) if r.trade_group_id is not None else None,
                    executed_at=r.executed_at,
                )
                for r in sorted(order_rows, key=_walk_key)
            ]
        return out

    async def group_orders(self, group_id: str) -> "list[OrderRow]":
        """A group's orders, each with its ``origin`` — what zts-live's I9 reads (§5.6)."""
        pk = await self._store.get_trade_group_id(group_id)
        if pk is None:
            return []
        return [row for _, row in await self._store.get_group_orders_with_ids(pk)]

    async def pnl_crosscheck(self, account: str) -> "list[PnlCrosscheckRow]":
        """The realized figure's cross-check, a list for the operator and never a page (§5.6):
        each closed group whose cash figure (``pnl_net``, Σ n(t) over its members) differs
        from the sum of its ``closed_positions`` rows' ``pnl_net`` — or which has no such rows —
        and each group holding a bare future, priced until stage 2 (``decisions/0072`` item 3).
        ``closed_positions`` mis-values cash-settled rows and drops legs ended by expiry or
        assignment; this lists those differences and nothing fixes them."""
        from .checks import pnl_crosscheck

        return await pnl_crosscheck(self._store, account)

    async def check(
        self,
        account: str,
        *,
        session_date: "date",
        now: "datetime | None" = None,
        broker_positions: "Mapping[str, Decimal | int] | None" = None,
    ) -> "CheckResult":
        """The invariant checks' runner, read-only (``tt_ledger.checks.run``). I3 compares
        ``broker_positions`` — the broker's positions read fresh by the caller,
        ``{security_id: signed qty}`` — and is ``unread`` without them."""
        from .checks import run

        return await run(
            self._store, account, session_date=session_date, now=now, broker_positions=broker_positions,
        )

    async def read_broker_positions(self, account: str) -> "dict[str, Decimal]":
        """The broker's positions for ``account`` read now (``GET /accounts/{a}/positions``,
        read-only) through this client's broker connection, as ``check`` takes them. Raises
        when no broker client was given or the read fails."""
        from .checks import signed_broker_positions

        if self._client is None:
            raise RuntimeError("no broker client: pass client= to LedgerClient to read positions")
        positions = await self._client.get_positions(self._accounts.to_account_number(account))
        return signed_broker_positions(positions, self._resolver)

    async def position(self, account: str, security_id: str) -> "PositionRow | None":
        return await self._store.get_position(account, security_id)

    async def positions(self, account: str, *, open_only: bool = True) -> "list[PositionRow]":
        """The account's positions -- ``positions`` never deletes a row once a security fully
        closes (docs/ingestion.md → Replay), so ``open_only`` (default) filters those flat
        (``quantity == 0``) rows out; pass ``open_only=False`` to see everything ever held."""
        rows = await self._store.get_positions(account)
        return [r for r in rows if not open_only or r.quantity != 0]

    async def closed_positions(self, account: str, security_id: str | None = None) -> "list[ClosedPositionRow]":
        return await self._store.get_closed_positions(account, security_id)

    async def securities_for(self, security_ids: "list[str]") -> "dict[str, SecurityRow]":
        """The securities dimension rows for a batch of ``security_id``s.

        The read twin of the ingest-side upsert (``record_order`` writes every
        leg's resolver output + vendor ``tt_symbol`` here): the broker-native
        symbol and product metadata for a security the ledger has seen. The
        primary consumer is trade-group order construction (a closing order
        needs the broker symbol the position rows deliberately don't carry).
        Missing ids are simply absent from the result -- a security the ledger
        has never ingested an order leg for has no row (e.g. a hypothetical
        transactions-only position); callers keep their own fallback.
        """
        rows = await self._store.get_securities(security_ids)
        return {row.security_id: row for row in rows}

    async def latest_balance(self, account: str) -> "BalanceSnapshotRow | None":
        """The most recent balance snapshot (stream- or sync-written) for ``account``."""
        return await self._store.get_latest_balance(account)

    async def balances(
        self, account: str, *, since: date | None = None, until: date | None = None,
    ) -> "list[BalanceSnapshotRow]":
        """The account's balance time series (NLV history), oldest first."""
        return await self._store.get_balances(account, start=since, end=until)

    # --- reconcile ---

    async def reconcile(
        self,
        account: str | None = None,
        *,
        since: date | None = None,
        settle_after: "timedelta | None" = None,
        dry_run: bool = False,
    ) -> "SyncResult":
        """Re-run reconcile without a broker pull (e.g. after backfilling data another way).

        ``settle_after`` overrides how much post-expiry account activity the lapse
        synthesis waits for before standing in for a missing broker settlement.
        Leave it unset for broker-backed accounts; pass ``timedelta(0)`` for paper,
        where no real settlement is ever coming (see ``synthesize_lapsed_settlements``).
        """
        from .ingest.reconcile import DEFAULT_SETTLE_AFTER

        return await reconcile(
            self._store, account, since=since,
            settlement_price=self._settlement_price,
            settle_after=DEFAULT_SETTLE_AFTER if settle_after is None else settle_after,
            dry_run=dry_run,
        )

    async def rebuild_positions(
        self, account: str | None = None, *, security_ids: "Iterable[str] | None" = None,
    ) -> "SyncResult":
        """Rebuild ``positions``/``closed_positions`` from transaction history
        (``ingest/replay.py``) -- no broker pull, safe to re-run any time after ``sync``.

        ``security_ids`` rebuilds only those of ``account``. A writer of transactions does not
        need it: ``import_transactions(rebuild_after=True)`` rebuilds what it wrote.
        A failure is in the result's ``errors``, not raised."""
        return await rebuild_positions_from_transactions(self._store, account, security_ids=security_ids)

    async def recompute_futures_pnl(self, account: str | None = None, *, dry_run: bool = False) -> list[dict]:
        """Re-stamp ``realized_pnl`` on futures-containing groups under the price-based
        semantics (``ingest.reconcile.recompute_futures_group_pnl``) — the one-time repair
        for groups stamped before the 2026-08-04 fix. Idempotent; returns the changes."""
        return await recompute_futures_group_pnl(self._store, account, dry_run=dry_run)

    async def misattributed_open_groups(self, account: str) -> list[dict]:
        """Open groups whose closes are attached to OTHER groups (Class B misattribution) --
        candidates for an operator ``regroup()`` decision; reconcile cannot repair them.
        Read-only; see ``ingest.reconcile.find_misattributed_open_groups``."""
        return await find_misattributed_open_groups(self._store, account)

    async def orphan_settlement_groups(self, account: str) -> list[dict]:
        """Open groups whose entire membership is unmatched closes — a settlement that arrived
        after its group was already closed and minted a phantom open group. Read-only; see
        ``ingest.reconcile.find_orphan_settlement_groups``."""
        return await find_orphan_settlement_groups(self._store, account)

    # --- remap ---

    async def remap_trade(
        self, group_id: str, *, strategy=None, bot=None, signal=None,  # noqa: ANN001
        strategy_type=None, reviewed_by: str,  # noqa: ANN001
    ) -> "TradeRow":
        return await remap_trade_group(
            self._store, group_id, strategy=strategy, bot=bot, signal=signal,
            strategy_type=strategy_type, reviewed_by=reviewed_by,
        )

    async def regroup(self, txn_ids: list[int], *, target: str | None, reviewed_by: str) -> "list[TradeRow]":
        return await regroup_transactions(self._store, txn_ids, target_group_id=target, reviewed_by=reviewed_by)

    async def link_order(self, tt_order_id: str, *, target: str | None, reviewed_by: str) -> "TradeRow":
        """Attach an unlinked order to ``target`` (a group_id) or a new group when None;
        already-synced ungrouped fills attach immediately, later fills follow on every sync."""
        return await link_order_to_group(
            self._store, tt_order_id, target_group_id=target, reviewed_by=reviewed_by
        )

    async def dismiss_trade(self, group_id: str, *, reviewed_by: str) -> "TradeRow":
        return await dismiss_trade_group(self._store, group_id, reviewed_by=reviewed_by)

    async def mark_unfilled(
        self, group_id: str, *, reviewed_by: str, reason: str = ""
    ) -> "TradeRow":
        """status=UNFILLED for an intent-only group whose order never filled.
        Raises if the group has any transactions (see the ingest docstring)."""
        return await mark_trade_group_unfilled(
            self._store, group_id, reviewed_by=reviewed_by, reason=reason
        )

    async def close(self) -> None:
        dispose = getattr(self._store, "dispose", None)
        if dispose is not None:
            await dispose()
        broker_close = getattr(self._client, "close", None)
        if broker_close is not None:
            await broker_close()
