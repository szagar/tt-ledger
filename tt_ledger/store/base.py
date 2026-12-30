"""The ``LedgerStore`` Protocol — the typed persistence seam (docs/storage.md).

Repositories depend on this Protocol, not on SQLAlchemy. One SQL implementation
(``SqlLedgerStore``) covers SQLite + Postgres; ``InMemoryStore`` is the test fake.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Protocol, runtime_checkable

from ..rows import (
    AccountRow,
    ActivityFilter,
    ActivityRow,
    BalanceSnapshotRow,
    ClosedPositionRow,
    EventRow,
    FillRow,
    LegDetailRow,
    LegRow,
    OpenGroupLegRow,
    OrderFilter,
    OrderRow,
    PositionRow,
    SecurityRow,
    TradeFilter,
    TradeGroupRow,
    TradeRow,
    TransactionBandPage,
    TransactionDetailRow,
    TransactionQuery,
    TxnRow,
)


@runtime_checkable
class LedgerStore(Protocol):
    # --- idempotent writes (conflict key in comments) ---
    async def upsert_account(self, row: AccountRow) -> None: ...      # nickname
    async def upsert_orders(self, rows: list[OrderRow]) -> list[int]: ...     # tt_order_id; returns surrogate ids, input order
    async def upsert_legs(self, rows: list[LegRow]) -> list[int]: ...         # (order_id, leg_index); returns surrogate ids, input order
    async def upsert_fills(self, rows: list[FillRow]) -> None: ...            # fill_id
    async def upsert_transactions(self, rows: list[TxnRow]) -> None: ...      # tt_transaction_id
    async def upsert_security(self, sec: SecurityRow) -> None: ...            # security_id
    async def upsert_positions(self, rows: list[PositionRow]) -> None: ...    # (account, security_id)
    async def upsert_closed_position(self, row: ClosedPositionRow) -> int: ...  # (account, security_id, opened_at, closed_at); returns surrogate id
    async def upsert_balance_snapshot(self, row: BalanceSnapshotRow) -> None: ...  # (account, captured_at, source)

    # --- linking + grouping ---
    async def link_transactions_to_orders(self, account: str) -> int: ...    # by tt_order_id
    async def link_orders_to_groups(self, account: str) -> int: ...          # orders.trade_group_id from member txns
    async def link_closed_positions_to_groups(self, account: str) -> int: ...  # closed_positions.trade_group_id from its closing order
    async def link_transactions_to_positions(
        self, links: list[tuple[str, int | None, int | None]],
    ) -> int: ...                                                            # (tt_transaction_id, position_id, closed_position_id); returns count updated
    async def upsert_trade_group(self, tg: TradeGroupRow) -> int: ...        # group_id; returns surrogate id
    async def add_trade_group_event(self, ev: EventRow) -> None: ...
    async def attach_transactions_to_trade_group(
        self, tt_transaction_ids: list[str], trade_group_id: int,
    ) -> int: ...                                                            # by tt_transaction_id; returns count updated
    async def move_transactions_to_group(
        self, txn_ids: list[int], trade_group_id: int | None,
    ) -> int: ...                                                            # by surrogate id (remap/regroup); returns count updated

    # --- reads (consolidated views, as methods) ---
    async def get_order(self, tt_order_id: str) -> OrderRow | None: ...
    async def get_position(self, account: str, security_id: str) -> PositionRow | None: ...
    async def get_position_id(self, account: str, security_id: str) -> int | None: ...
    async def get_positions(self, account: str) -> list[PositionRow]: ...
    async def get_closed_positions(self, account: str, security_id: str | None = None) -> list[ClosedPositionRow]: ...
    async def get_latest_balance(self, account: str) -> BalanceSnapshotRow | None: ...
    async def get_balances(self, account: str, start: date | None = None, end: date | None = None) -> list[BalanceSnapshotRow]: ...
    async def get_security(self, security_id: str) -> SecurityRow | None: ...
    async def get_securities(self, security_ids: list[str]) -> list[SecurityRow]: ...
    async def get_trade_group(self, group_id: str) -> TradeGroupRow | None: ...
    async def get_trade_group_by_id(self, trade_group_id: int) -> TradeGroupRow | None: ...
    async def get_trade_group_id(self, group_id: str) -> int | None: ...
    async def get_transactions_by_id(self, txn_ids: list[int]) -> list[TxnRow]: ...
    async def get_group_transactions(self, trade_group_id: int) -> list[TxnRow]: ...
    async def query_orders(self, f: OrderFilter) -> list[OrderRow]: ...
    async def query_orders_with_ids(self, f: OrderFilter) -> list[tuple[int, OrderRow]]: ...
    async def unified_trades(self, f: TradeFilter) -> list[TradeRow]: ...
    async def account_activity(self, f: ActivityFilter) -> list[ActivityRow]: ...
    async def last_activity_at(self, account: str) -> datetime | None: ...  # latest row with a security and a quantity

    # --- reads (order structure + paged transactions -- host UI drill-downs) ---
    async def get_group_orders_with_ids(self, trade_group_id: int) -> list[tuple[int, OrderRow]]: ...
    async def get_legs_for_orders(self, order_ids: list[int]) -> list[LegDetailRow]: ...
    async def get_fills_for_orders(self, order_ids: list[int]) -> list[FillRow]: ...
    async def query_transactions(self, q: TransactionQuery) -> tuple[list[TransactionDetailRow], int]: ...
    async def query_transaction_bands(self, q: TransactionQuery) -> TransactionBandPage: ...
    async def transaction_value_total(self, account: str) -> Decimal: ...
    async def get_open_position_groups(self, account: str | None = None) -> list[tuple[str, str, int]]: ...
    async def net_open_by_group(self, trade_group_ids: list[int]) -> dict[int, dict[str, int]]: ...
    async def open_group_legs(self, account: str | None = None) -> list[OpenGroupLegRow]: ...

    # --- reads (signed quantity + the invariant checks, v0.2.0) ---
    async def group_member_transactions(
        self,
        *,
        trade_group_ids: list[int] | None = None,
        account: str | None = None,
        open_only: bool = False,
    ) -> list[TxnRow]: ...                                                   # every row with a trade_group_id
    async def get_account_transactions(self, account: str) -> list[TxnRow]: ...
    async def get_transactions_for_orders(self, tt_order_ids: list[str]) -> list[TxnRow]: ...  # by tt_order_id
    async def get_account(self, nickname: str) -> AccountRow | None: ...
    async def get_trade_group_events(self, trade_group_ids: list[int]) -> list[EventRow]: ...
