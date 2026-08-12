"""Record/replay for LLM calls, so agent output can be scored without a key.

This lives beside `llm.py` rather than inside it because the two answer different
questions. `llm.py` is one POST a reviewer reads in one sitting; this is a file
format, a keying scheme and a failure mode. Folding them together would double
the length of the module whose selling point is that it is short.

The eval harness needs to score a prompt version in CI: offline, deterministic,
no `OPENROUTER_API_KEY`. That means a replay must never touch the network — not
"tries the tape first", but *cannot* reach `urlopen` at all — and a live call must
never be quietly served from a tape. Both directions are opt-in and explicit:
nothing here activates because a cassette file happens to exist on disk.

Keyed on model + system + prompt, so one file holds a whole eval sweep and an
edited prompt is a miss rather than a silently stale answer. `schema` is
deliberately not in the key: both agents pin one schema per prompt version, so
the prompt text moves with it. Editing a schema *without* touching its prompt is
the one change a cassette cannot notice — re-record after doing that.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

OFF = "off"
RECORD = "record"
REPLAY = "replay"
MODES = (OFF, RECORD, REPLAY)

ENV_PATH = "LLM_CASSETTE"
ENV_MODE = "LLM_CASSETTE_MODE"

FORMAT_VERSION = 1

# Everything a Completion needs. Checked on read, because a hand-edited cassette
# missing `completion_tokens` should fail here and not as a TypeError three
# frames away in llm.complete.
FIELDS = ("text", "model", "prompt_tokens", "completion_tokens", "seconds")


class CassetteError(RuntimeError):
    """The tape on disk is unusable."""


class CassetteMiss(CassetteError):
    """Replay was asked for an interaction the tape does not hold.

    Not an `LLMUnavailable`: `run.py` and `quality.py` both catch that and print
    "cannot reach a model", which is the wrong diagnosis and would let a stale
    tape read as a missing key. A miss means the request changed — re-record it.
    """


def key_for(*, model: str, system: str | None, prompt: str) -> str:
    """A stable hash of the request. Same three inputs, same key, any machine."""
    digest = hashlib.sha256("\x00".join((model, system or "", prompt)).encode())
    return digest.hexdigest()[:16]


@dataclass(frozen=True)
class Cassette:
    mode: str = OFF
    path: Path | None = None

    def __post_init__(self) -> None:
        if self.mode not in MODES:
            raise ValueError(f"cassette mode must be one of {MODES}, got {self.mode!r}")
        if self.mode != OFF and self.path is None:
            raise ValueError(f"cassette mode {self.mode!r} needs a path")

    def read(self, key: str) -> dict[str, Any]:
        """The recorded response for `key`, as Completion kwargs. Never a fallback."""
        assert self.path is not None
        if not self.path.exists():
            raise CassetteMiss(
                f"no cassette at {self.path}, so nothing to replay for key {key}.\n"
                f"  record it first: {ENV_MODE}={RECORD} {ENV_PATH}={self.path}"
            )
        interactions = self._document()["interactions"]
        entry = interactions.get(key)
        if entry is None:
            held = ", ".join(sorted(interactions)) or "(empty)"
            raise CassetteMiss(
                f"cassette {self.path} holds no interaction {key}.\n"
                f"  it holds {len(interactions)}: {held}\n"
                f"  the model, system prompt or user prompt changed — re-record with "
                f"{ENV_MODE}={RECORD}, or fix the request back."
            )
        response = entry.get("response") or {}
        missing = [f for f in FIELDS if f not in response]
        if missing:
            raise CassetteError(
                f"interaction {key} in {self.path} is missing {missing} — "
                f"it cannot rebuild a Completion"
            )
        return {f: response[f] for f in FIELDS}

    def write(self, key: str, response: Mapping[str, Any], *, request: Mapping[str, Any]) -> None:
        """Add one interaction, keeping every other one already on the tape."""
        assert self.path is not None
        missing = [f for f in FIELDS if f not in response]
        if missing:
            raise CassetteError(f"refusing to record a response missing {missing}")
        doc = self._document()
        # The request is stored whole, not hashed. A miss is diagnosed by diffing
        # the recorded prompt against the live one, and a key alone cannot do that.
        doc["interactions"][key] = {
            "request": dict(request),
            "response": {f: response[f] for f in FIELDS},
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n")

    def _document(self) -> dict[str, Any]:
        assert self.path is not None
        if not self.path.exists():
            return {"version": FORMAT_VERSION, "interactions": {}}
        try:
            doc = json.loads(self.path.read_text())
        except json.JSONDecodeError as exc:
            raise CassetteError(f"{self.path} is not valid JSON: {exc}") from exc
        if doc.get("version") != FORMAT_VERSION:
            raise CassetteError(
                f"{self.path} is cassette format {doc.get('version')!r}, "
                f"this code reads {FORMAT_VERSION}"
            )
        doc.setdefault("interactions", {})
        return doc


# Pass this as `complete(..., cassette=LIVE)` to force a real call whatever the
# environment says. Only an eval harness sets the env vars, but a caller that
# means "go to the network" should be able to say so.
LIVE = Cassette(mode=OFF)


def from_env(env: Mapping[str, str] | None = None) -> Cassette | None:
    """The cassette the environment asks for, or None for a normal live call.

    Both variables are required together. A path on its own does not imply replay:
    that is exactly the accident this seam exists to prevent.
    """
    env = os.environ if env is None else env
    mode = env.get(ENV_MODE)
    path = env.get(ENV_PATH)
    if mode is None and path is None:
        return None
    if mode is None:
        raise ValueError(
            f"{ENV_PATH} is set but {ENV_MODE} is not — refusing to guess between a "
            f"live call and a replay. Set {ENV_MODE} to one of {MODES}."
        )
    if mode not in MODES:
        raise ValueError(f"{ENV_MODE}={mode!r} is not one of {MODES}")
    if mode == OFF:
        return None
    if not path:
        raise ValueError(f"{ENV_MODE}={mode} needs {ENV_PATH}=<file>")
    return Cassette(mode=mode, path=Path(path))
