"""Database plumbing. Deliberately small — a connection, DDL, and run logging."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Iterator
from typing import Any

import psycopg2
from psycopg2.extensions import connection as Connection

from pipeline.config import DATABASE_URL, SCHEMA_FILE

log = logging.getLogger(__name__)


def connect(dsn: str | None = None) -> Connection:
    """Open a connection. Callers own the transaction."""
    return psycopg2.connect(dsn or DATABASE_URL)


def apply_schema(conn: Connection) -> None:
    """Apply sql/schema.sql. Idempotent — every statement is IF NOT EXISTS."""
    with conn.cursor() as cur:
        cur.execute(SCHEMA_FILE.read_text())
    conn.commit()
    log.info("schema applied")


@contextlib.contextmanager
def run_stage(conn: Connection, stage: str) -> Iterator[dict[str, Any]]:
    """Record one pipeline stage in public.pipeline_runs.

    Yields a dict the caller fills in with `rows_in` / `rows_out` / `detail`,
    already carrying the `run_id` of the row just minted. Handing the id out is
    what lets lineage reach the DATA: a stage stamps it on the rows it writes,
    so "which run produced this row" and "a bad deploy ran at 14:00, which rows
    did it touch" are answerable by a join rather than by a timestamp guess.

    On an exception the row is marked failed and the exception re-raised — a
    stage that blew up must never be recorded as ok.
    """
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO public.pipeline_runs (stage, status) VALUES (%s, 'running') "
            "RETURNING run_id",
            (stage,),
        )
        run_id = cur.fetchone()[0]
    conn.commit()

    stats: dict[str, Any] = {
        "run_id": run_id,
        "rows_in": None,
        "rows_out": None,
        "detail": None,
    }
    try:
        yield stats
    except Exception as exc:
        # ROLL BACK FIRST. Without this, the commit below would also commit
        # whatever partial work the failing stage had already written — so a
        # stage that died halfway through leaves a half-built table behind AND
        # a row saying 'failed', which is the worst of both: the run log tells
        # you it failed while the data claims otherwise.
        #
        # Found by the silver author, who verified it has teeth: removing the
        # equivalent guard there left silver holding 100 rows instead of 10,280.
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE public.pipeline_runs SET status='failed', finished_at=now(), "
                "detail=%s WHERE run_id=%s",
                (f"{type(exc).__name__}: {exc}"[:2000], run_id),
            )
        conn.commit()
        log.error("stage %s FAILED: %s", stage, exc)
        raise
    else:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE public.pipeline_runs SET status='ok', finished_at=now(), "
                "rows_in=%s, rows_out=%s, detail=%s WHERE run_id=%s",
                (stats["rows_in"], stats["rows_out"], stats["detail"], run_id),
            )
        conn.commit()
        log.info(
            "stage %s ok (in=%s out=%s)%s",
            stage,
            stats["rows_in"],
            stats["rows_out"],
            f" — {stats['detail']}" if stats["detail"] else "",
        )
