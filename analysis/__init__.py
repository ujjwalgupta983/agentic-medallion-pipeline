"""One-off analyses that answer a question, rather than build a table.

Separate from `pipeline` on purpose. Nothing here runs as part of `make run`,
nothing here writes to the database, and nothing downstream imports it. These
are arguments — each module measures one claim about the data and prints a
report a reviewer can re-run and disagree with.
"""

from __future__ import annotations
