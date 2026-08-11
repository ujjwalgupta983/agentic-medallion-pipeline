"""Configuration, resolved from the environment with working defaults."""

from __future__ import annotations

import os
from pathlib import Path

# Repo root, derived from this file's location rather than the cwd, so the
# pipeline works the same whether it is run from the root or from anywhere else.
ROOT = Path(__file__).resolve().parents[2]

DATA_FILE = Path(os.environ.get("TURGON_DATA_FILE", ROOT / "data" / "raw_tickets.csv"))
SCHEMA_FILE = ROOT / "sql" / "schema.sql"

PG_PORT = os.environ.get("TURGON_PG_PORT", "5434")

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    f"postgresql://turgon:turgon@localhost:{PG_PORT}/tickets",
)

# The 13 source columns, in file order. This ordering is load-bearing: the row
# hash is computed over the values in this sequence, so changing it changes
# every hash. Treat it as frozen.
SOURCE_COLUMNS: tuple[str, ...] = (
    "ticket_id",
    "created_at",
    "resolved_at",
    "category",
    "priority",
    "status",
    "building",
    "description",
    "submitted_by",
    "assigned_to",
    "resolution_notes",
    "cost",
    "sla_hours",
)

EXPECTED_ROWS = 10_280
