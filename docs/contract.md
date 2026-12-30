# The ledger's contract — `v0.2.0`

The ledger's one written contract (`decisions/0021` item 1, in zts-lab, which is the
specification of record). It says what the ledger accepts, what it publishes, which
corrections it offers and which invariants it guarantees. It is versioned with the package:
a change to any guarantee here is a change to this document and to the version first.

The tag is defined in zts-lab `ORDERS.md` §5.6 (at `spec-2026-12-16c`) (*tt-ledger's readers-and-checks tag*), with the
invariants' forms in §5.5, and by `decisions/0069` and `decisions/0072`. This tag makes **one
change to the write path**: a registered fill opens or closes by its own group's signed net
(`decisions/0069`). Everything else in it is this document, a check or a read.

Each guarantee is marked **true at this tag** or **due at stage 2**. Stage 2 is tt-ledger's
next stage, at rollout rung 1b, when the ledger service moves into zts-live.

## 1. Facts

What the ledger accepts, and by which key. Each fact is idempotent on its key: a re-sync, a
replay or a restart adds nothing (I1). *True at this tag.*

| Fact | How it arrives | Key |
|---|---|---|
| a group opened at submit, with its intent (strategy type, bot, signal, risk, structure) | `open_trade_group` | its `group_id` (minted) |
| an order registered at submit, optionally to a group | `record_order(OrderInput(trade_group=…))` | `tt_order_id` (when known) |
| a broker order, its legs and fills | the pull (`sync`), the stream (`apply_fill`) | `tt_order_id`; `(order, leg_index)`; `fill_id` |
| a broker transaction | the pull, `import_transactions` | `tt_transaction_id` |
| a position snapshot | the pull | `(account, security_id)` |
| a balance snapshot | the pull, the stream | `(account, captured_at, source)` |

**Due at stage 2:**

- **A conflicting second fact is refused and pages** (`0021` item 2). At this tag the pull
  overwrites every column on conflict (`store/sql.py`, the order and leg upserts), so a fact can
  change.
- **Membership by registration** (`0021` item 4), including the to-open exception applied in the
  ledger. At this tag a to-open fill on a closing child stays in its group, filed by the group's
  signed net. zts-live applies the exception from its order event log (`decisions/0072` item 1).
- **One transaction split across groups** (`0072` item 2). At this tag an allocation close's
  rows stay where the routing puts them, and zts-live's book carries the allocation.
- **Futures P&L from the broker's cash** (`0072` item 3). See §2.3.
- **Settlement as an event.** At this tag a settlement is a `Receive Deliver` transaction (or a
  row tt-ledger synthesizes for a missing one, `lapse-…`).
- The order identity fields of `decisions/0022` and `trade.joined`.

**Caveat, true at this tag: a position snapshot is upserted, never cleared.** A position the
broker stops reporting keeps its last row in `positions` until a later snapshot reports it again
or a positions rebuild writes it (`PositionRepository.upsert`). The stored table can therefore
hold a **stale row**. Removing such rows on the pull would be a second write-path change, which
this tag does not make. So nothing that checks the broker reads that table: I3 compares a
**fresh read** of the broker's positions (§4). *Due at stage 2:* the stale row's end.

## 2. Reads

Every published read is a `LedgerClient` method returning the row types of `tt_ledger.rows`.

### 2.1 Signed quantity

No read decides open or close from the action's label (`decisions/0034` item 5). Every quantity
a read returns is **q(t)**, defined in zts-lab `ORDERS.md` §5.5 and implemented once in
`tt_ledger.signed`:

- a `Trade` row's quantity, signed by its action: **+ for a buy, − for a sell**. A `Receive
  Deliver` delivery with a trade-like action is signed the same way;
- a **removal row** (`Expiration`, `Assignment`, `Exercise`, `Cash Settled Assignment`,
  `Cash Settled Exercise`) moves the holding toward zero by its quantity, once per security and
  event:
  - the cash partner of a cash-settled assignment counts 0 when the removal row of the same
    security and instant exists;
  - a stamped closing action gives the sign; with no action, the sign is against the holding at
    that point in the walk, and the row counts 0 when the holding is flat;
- a `Money Movement` row counts 0.

**The walk** takes a security's rows by `executed_at`, then `tt_transaction_id`. **open(g, s)**
is Σ q(t) over group *g*'s own transactions on security *s*.

### 2.2 The reads zts-live calls

Each has a contract test, run on the in-memory and the SQL store alike
(`tests/test_contract_reads.py`). The four marked *new* arrive at this tag.

| Read | Returns | Signs and names |
|---|---|---|
| `signed_open_by_group(group_pks)` *new* | `{pk: {security_id: int}}` | open(g, s): long +, short −. Every security the group traded, zero included. A group with no transaction is absent |
| `group_positions(account)` *new* | the same map | every **open** group of the account |
| `net_open_by_group(group_pks)` | `{pk: {security_id: int}}` | \|open(g, s)\|, a magnitude kept for present callers. Read signs from `signed_open_by_group` |
| `open_position_shares(account)` | `{(account, security_id): [OpenGroupLegRow]}` | each open group's stake while its open(g, s) ≠ 0. `signed_net_open` = open(g, s), `net_open` its magnitude, `direction` its sign. `average_open_price` is the price of the parts of fills that moved the group's holding away from zero |
| `open_position_groups(account)` | `{(account, security_id): pk}` | a group claims a security while its open(g, s) ≠ 0; the newest such group wins. The per-group answer is `open_position_shares` |
| `order_transactions(tt_order_ids)` *new* | `{tt_order_id: [OrderTxnRow]}` | each row's `action`, `q` and the public `group_id` it lies in (None for none): for zts-live's I6 and I8 |
| `group_orders(group_id)` *new* | `[OrderRow]` | each with its `origin`: for zts-live's I9 |
| `pnl_crosscheck(account)` *new* | `[PnlCrosscheckRow]` | §2.3. A list, not a page |
| `trade(group_id)`, `trades(**filter)` | `TradeRow` | `realized_pnl` gross; `total_fees`; `pnl_net` = `realized_pnl` − `total_fees`, the reported figure (§2.3) |
| `trade_detail(group_id)` | `(orders, [ActivityRow])` | the group's orders and member transactions, actions as the broker recorded them |
| `orders(**filter)`, `order_details(**filter)` | `OrderRow`, `OrderDetail` | as recorded |
| `account_activity(account, **filter)` | `[ActivityRow]` | `order_trade_group_id` is the registration |
| `transactions(**filter)` | `([TransactionDetailRow], total)` | paged, newest first |
| `transaction_value_total(account)` | `Decimal` | Σ `value` as stored: the paper-balance primitive |
| `positions(account)` | `[PositionRow]` | the broker's snapshot as last pulled for a live account, which can hold a stale row (§1); the rebuild from transactions for a paper one |
| `read_broker_positions(account)` | `{security_id: Decimal}` | the broker's positions **read now** (`GET /accounts/{a}/positions`, read-only) through the client's broker connection, signed long + / short −: what `check` takes for I3. Raises with no broker client or on a failed read |

The commands zts-live calls are `open_trade_group`, `record_order`, `mark_unfilled`,
`import_transactions` (with `rebuild_after`, the positions of every security it wrote are rebuilt in
the same call), `rebuild_positions` (whole, or only the `security_ids` named) and `reconcile`. A failed
reconcile or rebuild is in the result's `errors`, not raised, so the caller reads them. The SDK also offers `check`
(§4).

The `rows` helpers `action_nets_as_trade` and `is_position_removal` read the action's label.
They are kept for zts-live's present book. zts-live's move to this tag switches the book to the
signed reads.

### 2.3 The realized figure

A group's result is the broker's cash (`decisions/0041` item 13):

- **`pnl_net` = Σ v(t) − Σ f(t) = Σ n(t)** over the group's member transactions, settlement rows
  included. A `Money Movement` row is no group's member.
- The terms: v(t) is `value` signed by `value_effect` (`Credit` +, `Debit` −); f(t) is the four
  fee columns summed as magnitudes; n(t) is `net_value` signed by `net_value_effect`.
- A row with no effect (a paper fill) carries its value already signed.
- The sums are plain `Decimal`s, never rounded.

**It is published only at a group's full close.** `realized_pnl` (gross) and the lifecycle's
`total_fees` are stamped then, and None while the group is open. A fill that crosses zero is
split at zero in quantity, never in cash: its whole value stays on its row. zts-live computes a
closed side's loss itself.

**Exception, true at this tag** (`decisions/0072` item 3): a **bare future's** legs are priced,
not cash, until stage 2. Its P&L is paid by mark-to-market rows that belong to no group.

`pnl_crosscheck(account)` lists:

- each closed group whose cash figure differs from the sum of its `closed_positions` rows'
  `pnl_net`, or which has none;
- each group holding a bare future.

`closed_positions`, the lots replayed at prices, is a cross-check and never the reported figure.
It mis-values cash-settled rows and drops legs ended by expiry or assignment. At this tag the
cross-check lists those differences and nothing fixes them.

### 2.4 Plain sums, and where the clamp stays

There are two kinds of group:

- **On the intent path:** a group opened by `open_trade_group` (`origin = zts`), holding
  registered orders.
- **Routed heuristically:** a group reconcile mints from unregistered activity
  (`origin = broker`).

The readers and I3 use the plain Σ q(t) for every group.

**Intent-path groups follow `decisions/0069`; true at this tag:**

- **Open or close by the net.** Every row of a registered order is the group's member. It opens
  or closes by the group's own signed net, never its action.
- **Crossing zero.** A row that crosses zero closes as far as zero and opens the rest.
- **Status and full close** come from the same plain sum. Exit events (`partial_exit`,
  `full_exit`) and the close's cause come from the net.
- **The group's fields** — quantity (peak \|Σ q\|), premium and fees (its opening rows', whole) —
  are a function of its member set. So the same facts in any arrival order give the same group
  (I2).
- **A registered fill on a group that is no longer open reopens it.** Its `status` goes back
  to `open`, and `closed_at` and `realized_pnl` are cleared. A `reopened` event is recorded,
  and the checks report it.

**A heuristically routed group keeps stage 1's walk.** Its close stops at what the group holds,
for its status and full close, since one of its rows can close lots of several groups. On such a
group, a row that closed more than the group held reads past zero in the readers while the group
reads closed. I3 balances either way, because it sums the account.

## 3. Commands

The operator's corrections (`decisions/0021` item 5), each taking who (`reviewed_by`):
`remap_trade`, `regroup`, `link_order`, `dismiss_trade` and `mark_unfilled`. *True at this tag:* they
recompute the projections they touch.

**Due at stage 2:** each correction recorded as an appended fact with its reason, so a
recomputation reproduces it. At this tag I7's recomputation does not see a correction, so a
corrected paper group reads as a difference.

## 4. Invariants

`tt_ledger.checks.run(store, account, *, session_date, broker_positions=None)` returns a
`CheckResult`. It is a list of `Violation`, each
`{invariant, account, security_id, group_id, expected, actual, detail}`, and it has an
`unread` list: the invariants neither checked nor violated this run. A clean run is an empty
result with an empty `unread`.

**I3's broker side is a fresh read** (the operator, 2026-12-16):

- `broker_positions` is the broker's position per `security_id`, signed, read from the broker
  when the check runs (`signed_broker_positions` turns `get_positions`' rows into it); a
  security it omits is flat.
- It is never the stored `positions` table, which can hold a stale row (§1).
- With no `broker_positions`, I3 on a live account is **unread**: `"I3"` in `unread`, neither a
  pass nor a violation. The library never falls back to the stored table.

Further:

- `security_id` and `group_id` (the public UUID) are None where the invariant has none.
- The runner writes nothing. I7's recomputation runs in an in-memory store.
- **Tolerance: exact equality.** Quantities are integers. Money is `Decimal` at the store's
  scale, compared unrounded.
- `tt-ledger check --account A [--session-date D]` reads a live account's positions itself, with
  tt-ledger's tastytrade client and the login's credentials from `accounts.toml`, read-only. It
  prints each violation, and each unread invariant with the read's error.
  - **Exit codes:** 0 clean; 1 on any violation; 2 when nothing was violated but an invariant
    was unread (a failed read), which is not a pass.
- zts-live runs the checks as `ledger-check` under the read role, after the day's last sync and
  at `ledger.i5.deadline`, passing the positions it reads fresh. It pages each violation on
  `ledger-health`'s channel.

| | Stage-1 form (zts-lab `ORDERS.md` §5.5) | Runs in | At this tag |
|---|---|---|---|
| **I1** a fill or transaction applied once | transaction and fill ids unique; for a live order, per order and security, Σ fill quantity = Σ \|q(t)\| of its `Trade` rows, and ≤ its legs' quantity. A paper account checks only the ids. A live order is checked once it has a fill row, or a `Trade` row older than `ledger.sync_interval` | tt-ledger | true: check and property test |
| **I2** projections a function of the facts | the same facts in any order, with duplicates, give the same projections | tt-ledger | true: property test only (`tests/test_invariants_property.py`) |
| **I3** the account balances | a live account's broker positions, **read fresh when the check runs** and signed, equal Σ open(g, s) over its groups plus the unowned remainder's Σ q(t). The detail names each group's part. Without a fresh read: `unread` | tt-ledger | true |
| **I4** net is gross less fees | per transaction n = v − f; per closed position `pnl_net` = `realized_pnl` − `fees`; per closed group `total_fees` = Σ f and `pnl_net` = Σ n. A row with no `value` (a synthesized lapse) and a bare-future group are outside the last two | tt-ledger | true |
| **I5** an expired leg closed by the deadline | Σ q(t) = 0 on every security past its expiry. Each settlement row has a named price: a broker row names the broker, a composed row (`lapse-…`, `paper-…`) must carry its price | tt-ledger | true |
| **I6** platform orders and fills in their trade | joins the order event log, on `order_transactions` | zts-live | read shipped |
| **I7** a stored projection equals its recomputation | a paper account's positions, closed positions and each group's status, quantity, premium, fees and realized P&L | tt-ledger | true |
| **I8** a fill's action equals its child's label | joins the order event log, on `order_transactions` | zts-live | read shipped |
| **I9** another origin's order in a trade only by a recorded path | joins the order event log, on `group_orders` | zts-live | read shipped |
| **reopened** | a registered fill reopened a group no longer open, reported for its session | tt-ledger | true |

**Caveat:** the stored `positions` table can hold a stale row (§1), which is why I3 never
reads it.

## 5. The public surface

zts-live imports only the four public modules of `decisions/0021` item 6: **`tt_ledger.sdk`,
`tt_ledger.rows`, `tt_ledger.money` and `tt_ledger.enums`**. zts-live enforces this with an
import-linter contract (zts-lab `ORDERS.md` §5.6).

**Stage-1 exceptions**, zts-live's imports from outside the four at `09bad86`. They end when the
service moves to zts-live at stage 2:

- `tt_ledger.identity.AccountMapper` (`shared/ledger.py`, `paper/ledger.py`);
- `tt_ledger.ingest.broker.BrokerTransaction` (`paper/ledger.py`, `shared/paper_balance.py`,
  `scripts/process_expirations.py`);
- `tt_ledger.identity.securities.ResolvedSecurity` and the private
  `_instrument_type_to_product_type` (`shared/ledger.py`'s resolver). zts-live's move to this
  tag replaces the private one with its own copy;
- in a script only, `tt_ledger.identity.LoginConfig` and `tt_ledger.ingest.tastytrade_client`
  (`scripts/capture_product_info.py`).

Everything else in tt-ledger is internal and may change between tags. That includes
`tt_ledger.signed` and `tt_ledger.checks`, which the SDK exposes as `signed_open_by_group`,
`check` and their siblings.

## 6. Changes

- **Next tag** (zts-lab `decisions/0091`): `import_transactions` takes `rebuild_after`, which
  rebuilds the positions of the securities it wrote and no others; `rebuild_positions` takes
  `security_ids`. Without them nothing changes. No schema migration.
- **`v0.2.0`** (the readers-and-checks tag, zts-lab `spec-2026-12-16c`):
  - this contract;
  - signed quantity in every read;
  - the four new reads;
  - the invariant checks and `tt-ledger check`, with I3 on a fresh broker read;
  - `decisions/0069` on the intent path, with `reopened`.

  No schema migration: `reopened` is a new value of the event-type string column.
- **`v0.1.0`**: the first tag, before any change (`decisions/0021` item 10).
