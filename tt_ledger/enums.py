"""Domain enums. See docs/schema.md → Enums. Implemented for real (concrete values)."""

from __future__ import annotations

from enum import StrEnum


class Origin(StrEnum):
    ZTS = "zts"          # initiated by the automated host system
    BROKER = "broker"    # placed directly at the broker / any non-automated source


class Ingest(StrEnum):
    OMS_SUBMIT = "oms_submit"
    ORDER_HISTORY = "order_history"
    IMPORT = "import"


class ReviewStatus(StrEnum):
    NEEDS_REVIEW = "needs_review"
    CONFIRMED = "confirmed"
    IGNORED = "ignored"
    #: Operator-flagged bad data (fabricated/unrepairable rows): excluded from
    #: analytics (sweeps, trade_facts) but retained for audit. Distinct from
    #: IGNORED (an attribution-review verdict).
    INVALID = "invalid"


class OrderStatus(StrEnum):
    PENDING = "pending"
    SUBMITTED = "submitted"
    WORKING = "working"
    FILLED = "filled"
    PARTIALLY_FILLED = "partially_filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"
    EXPIRED = "expired"


class TradeGroupStatus(StrEnum):
    OPEN = "open"
    CLOSED = "closed"
    EXPIRED = "expired"
    ASSIGNED = "assigned"
    EXERCISED = "exercised"
    MIXED = "mixed"
    # Opened in intent, never traded: the group exists because an order was
    # submitted (record_order pre-attributes the group at submit time), but that
    # order reached a terminal state without a single fill -- expired unfilled,
    # cancelled, or rejected. No position ever existed, so there is nothing to
    # close and nothing to settle.
    #
    # Deliberately NOT reusing EXPIRED, which is the opposite situation: an
    # ORDER can expire unfilled, but a GROUP that is `expired` traded and was
    # held to settlement (it has fills and realized P&L). Sharing the word would
    # file "never traded" alongside "rode to expiry" and corrupt settlement-rate
    # analysis. `OrderStatus.EXPIRED` and `TradeGroupStatus.EXPIRED` are
    # different vocabularies about different objects.
    UNFILLED = "unfilled"


class StrategyType(StrEnum):
    SINGLE = "single"
    VERTICAL = "vertical"
    CALENDAR = "calendar"
    DIAGONAL = "diagonal"
    IRON_CONDOR = "iron_condor"
    IRON_BUTTERFLY = "iron_butterfly"
    STRADDLE = "straddle"
    STRANGLE = "strangle"
    BUTTERFLY = "butterfly"
    CONDOR = "condor"
    RATIO = "ratio"
    COVERED = "covered"
    COLLAR = "collar"
    CUSTOM = "custom"
    FUTURE = "future"
    FUTURE_SPREAD = "future_spread"


class TradeGroupEventType(StrEnum):
    ENTRY = "entry"
    PARTIAL_EXIT = "partial_exit"
    FULL_EXIT = "full_exit"
    ROLL = "roll"
    ADJUSTMENT = "adjustment"
    EXPIRATION = "expiration"
    ASSIGNMENT = "assignment"
    EXERCISE = "exercise"
    # A registered fill landed on a group that was no longer open, and reopened it
    # (decisions/0069; zts-lab ORDERS.md §5.6). The invariant checks report it.
    REOPENED = "reopened"


class ProductType(StrEnum):
    S = "S"    # stock
    I = "I"    # index
    F = "F"    # future
    OS = "OS"  # option on stock
    OI = "OI"  # option on index
    OF = "OF"  # option on future
    CR = "CR"  # crypto
