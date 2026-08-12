"""Configuration, resolved from the environment with working defaults.

Imported by everything, so this is where `.env` is loaded — once, before any other
module reads os.environ. Doing it in each entry point instead would mean every new
entry point is a chance to forget, and forgetting reproduces the trap this fixed: a
key sitting in .env was invisible to the code, and `make agents` told somebody who
had just configured a key that no key was configured.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# Repo root, derived from this file's location rather than the cwd, so the
# pipeline works the same whether it is run from the root or from anywhere else.
ROOT = Path(__file__).resolve().parents[2]

# override=False is the load-bearing argument: a variable already in the real
# environment WINS over the file. So `OPENROUTER_API_KEY=... make agents` and a CI
# secret both beat a stale .env on someone's laptop, which is the precedence order
# every other tool uses and the only one that makes an explicit override possible.
#
# A missing .env is silence, not an error — most checkouts will never have one, and
# nothing in the pipeline needs it. Loading here rather than in each entry point is
# deliberate: this module is imported by all of them, so there is one place to get
# it right instead of one place per CLI to forget.
load_dotenv(ROOT / ".env", override=False)

DATA_FILE = Path(os.environ.get("TURGON_DATA_FILE", ROOT / "data" / "raw_tickets.csv"))
SCHEMA_FILE = ROOT / "sql" / "schema.sql"

PG_PORT = os.environ.get("TURGON_PG_PORT", "5434")

# lock_timeout turns a hang into a legible error. Without it, a connection
# holding ACCESS SHARE while idle-in-transaction against another that wants
# ACCESS EXCLUSIVE (silver's TRUNCATE) waits forever, and the symptom is a test
# run that never returns rather than one that fails. 15s is far longer than any
# real operation here, so it only ever fires on a genuine deadlock.
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    f"postgresql://turgon:turgon@localhost:{PG_PORT}/tickets?options=-c%20lock_timeout%3D15s",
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
