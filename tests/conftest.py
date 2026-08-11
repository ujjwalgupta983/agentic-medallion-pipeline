from __future__ import annotations

import pytest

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
