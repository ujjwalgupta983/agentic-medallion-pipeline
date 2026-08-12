from __future__ import annotations

import pytest
from psycopg2.extensions import TRANSACTION_STATUS_IDLE

from pipeline import db
from pipeline.config import DATABASE_URL


@pytest.fixture(scope="session")
def conn():
    """A connection to the dev Postgres, or skip.

    Integration tests are skipped rather than failed when Postgres isn't up, so
    `make test` is useful before `make up` — the unit tests carry the fidelity
    guarantees and need no database at all.
    """
    try:
        c = db.connect(DATABASE_URL)
    except Exception as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"no Postgres at {DATABASE_URL}: {exc}")
    db.apply_schema(c)
    yield c
    c.close()


@pytest.fixture(autouse=True)
def end_transaction(request):
    """Leave the shared connection with no transaction open after each test.

    psycopg2 opens a transaction on the first query and keeps it open until
    something commits or rolls back, so a session-scoped connection sits
    idle-in-transaction between tests holding ACCESS SHARE on everything it
    touched. The next test that wants ACCESS EXCLUSIVE from a second connection
    — silver's TRUNCATE, run.main's own connection — then waits out
    lock_timeout (15s, set in config.DATABASE_URL) and fails with a stack trace
    pointing at the innocent test rather than the one still holding the lock.
    test_run.py already worked around this by hand with its `idle` fixture;
    this makes the guarantee apply everywhere.

    A rollback is safe rather than lossy because every stage commits its own
    work before returning — bronze, silver and gold each end in `conn.commit()`
    — so nothing a later test depends on is ever sitting uncommitted here. The
    only thing rolled back is a read's implicit transaction.

    Keyed on `conn` being in the test's fixture closure so the 400+ tests that
    need no database stay database-free: requesting `conn` unconditionally
    would make the entire suite skip whenever Postgres is down, which is the
    property the `conn` fixture's own docstring exists to protect.
    """
    if "conn" not in request.fixturenames:
        yield
        return
    c = request.getfixturevalue("conn")
    # Asserted, not assumed: with the rollback below removed, 127 of the 133
    # integration tests begin on a connection that is already mid-transaction —
    # the state that turns a later TRUNCATE into a 15s lock_timeout blaming the
    # wrong test. A higher-scoped fixture that opens a transaction and does not
    # end it would reintroduce that silently; this says so on the spot instead.
    assert c.get_transaction_status() == TRANSACTION_STATUS_IDLE, (
        f"{request.node.nodeid} began with a transaction already open on the "
        "shared connection — a wider-scoped fixture ended without commit or rollback"
    )
    yield
    c.rollback()
