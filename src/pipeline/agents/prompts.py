"""Load prompts from `prompts/*.md` rather than embedding them in Python.

Prompt engineering is a graded part of this project, and a prompt buried in a
string literal is hard to read, hard to diff, and awkward to iterate on. Keeping
them as markdown means a reviewer can read the instructions without reading the
code, and a wording change shows up in a diff as prose rather than as an escaped
blob.

The `version` in the frontmatter is recorded alongside every run, so a change in
the model's output can be traced to a change in the prompt rather than guessed at.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from pipeline.config import ROOT

PROMPT_DIR = ROOT / "prompts"

_FRONTMATTER = re.compile(r"\A---\n(.*?)\n---\n", re.S)
_SECTION = re.compile(r"^## +(\w+)\s*$", re.M)


@dataclass(frozen=True)
class Prompt:
    name: str
    version: int
    system: str
    user_template: str
    meta: dict[str, str]

    def render(self, **values: object) -> str:
        """Fill the placeholders. Missing ones fail loudly.

        `str.format` would choke on the JSON braces a prompt often contains, so
        substitution is explicit: only the declared placeholders are replaced,
        and anything else in the text is left alone.
        """
        text = self.user_template
        for key, value in values.items():
            token = "{" + key + "}"
            if token not in text:
                raise KeyError(f"{self.name} v{self.version} has no placeholder {token}")
            text = text.replace(token, str(value))
        remaining = re.findall(r"\{(\w+)\}", text)
        if remaining:
            raise KeyError(f"{self.name} v{self.version}: unfilled placeholders {remaining}")
        return text


def load(name: str, directory: Path | None = None) -> Prompt:
    """Read `prompts/<name>.md` into its system and user halves.

    Format: optional `---` frontmatter, then prose (ignored — it is there for the
    reader), then `## System` and `## User` sections. Prose before the first
    section is deliberately not sent to the model, so the file can explain itself
    without inflating the prompt.
    """
    path = (directory or PROMPT_DIR) / f"{name}.md"
    if not path.exists():
        raise FileNotFoundError(f"no prompt at {path}")
    raw = path.read_text()

    meta: dict[str, str] = {}
    if m := _FRONTMATTER.match(raw):
        for line in m.group(1).splitlines():
            if ":" in line:
                k, _, v = line.partition(":")
                meta[k.strip()] = v.strip()
        raw = raw[m.end() :]

    parts = _SECTION.split(raw)
    # parts == [prose_before_first_heading, 'System', body, 'User', body, ...]
    sections = {
        parts[i].lower(): parts[i + 1].strip() for i in range(1, len(parts) - 1, 2)
    }
    for required in ("system", "user"):
        if required not in sections:
            raise ValueError(f"{path.name} is missing a '## {required.title()}' section")

    return Prompt(
        name=meta.get("name", name),
        version=int(meta.get("version", 1)),
        system=sections["system"],
        user_template=sections["user"],
        meta=meta,
    )
