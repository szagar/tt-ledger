"""Shared test fixtures.

Per docs/implementation-notes.md, repository/ingest tests must run against BOTH backends.
``store_url`` parametrizes over SQLite (always) and Postgres (when TT_LEDGER_TEST_PG is set).
"""

from __future__ import annotations

import os

import pytest

_URLS = ["sqlite+aiosqlite:///:memory:"]
if os.getenv("TT_LEDGER_TEST_PG"):
    _URLS.append(os.environ["TT_LEDGER_TEST_PG"])  # e.g. postgresql+asyncpg://user@localhost/ledger_test


@pytest.fixture(params=_URLS)
def store_url(request) -> str:  # noqa: ANN001
    return request.param


@pytest.fixture(params=["memory", "sql"])
async def ledger_store(request, store_url):  # noqa: ANN001
    """A clean store of each kind: the in-memory fake, then SQL on every ``store_url``
    (``decisions/0021`` item 8: the contract's tests run on both alike)."""
    from tt_ledger.schema import metadata
    from tt_ledger.store.memory import InMemoryStore
    from tt_ledger.store.sql import SqlLedgerStore

    if request.param == "memory":
        yield InMemoryStore()
        return
    store = SqlLedgerStore(store_url)
    async with store._engine.begin() as conn:
        await conn.run_sync(metadata.drop_all)
    await store.create_all()
    yield store
    await store.dispose()
