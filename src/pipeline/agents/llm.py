"""A minimal OpenRouter client.

OpenRouter speaks the OpenAI chat-completions shape, so this is one POST to one
endpoint. That is why it uses `urllib` from the standard library rather than
pulling in an SDK: the whole client is forty lines a reviewer can read in one
sitting, and the project's stated position is that a dependency has to earn its
place. An SDK would earn it if we needed streaming, tool loops, or retries with
backoff. We need none of those — one request, one JSON document back.

Model choice is a cost decision, made explicitly. Mapping seventy short strings
onto eleven categories is not a frontier-model task; a small free model is the
right tool, and demonstrating that is better cost-thinking than reflexively
reaching for the most capable thing available. The model is configurable, so the
claim is testable rather than asserted.
"""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any

log = logging.getLogger(__name__)

API_URL = "https://openrouter.ai/api/v1/chat/completions"

# Free, instruction-tuned, and one of the few free models that supports a JSON
# schema response format — which is what lets us constrain the output to a closed
# set of categories rather than asking politely in the prompt.
# Chosen by testing, not by reading the model list. Of the free models that
# advertise structured-output support, this one actually returns the requested
# field names, is the fastest of those tested (20s vs 30s), and emits the most
# compact JSON (173 completion tokens vs 368). See categories._KEY_ALIASES for
# what the ones that don't honour it return instead.
DEFAULT_MODEL = os.environ.get("OPENROUTER_MODEL", "google/gemma-4-26b-a4b-it:free")


class LLMUnavailable(RuntimeError):
    """No API key, or the endpoint could not be reached.

    Raised rather than silently falling back, because a silent fallback would let
    a run *look* successful while the agent never actually ran — and the whole
    point of this exercise is measuring what the agent contributes.
    """


@dataclass
class Completion:
    text: str
    model: str
    prompt_tokens: int
    completion_tokens: int
    seconds: float

    @property
    def total_tokens(self) -> int:
        return self.prompt_tokens + self.completion_tokens


def complete(
    prompt: str,
    *,
    system: str | None = None,
    schema: dict[str, Any] | None = None,
    model: str | None = None,
    timeout: int = 120,
) -> Completion:
    """One chat completion. Returns the raw text plus what it cost.

    `schema` requests a JSON-schema-constrained response. Not every model honours
    it, which is why the caller still validates what comes back — a schema you
    asked for is not a schema you got.
    """
    key = os.environ.get("OPENROUTER_API_KEY")
    if not key:
        raise LLMUnavailable(
            "OPENROUTER_API_KEY is not set.\n"
            "  Get a free key at https://openrouter.ai/keys, then:\n"
            "    export OPENROUTER_API_KEY=sk-or-...\n"
            "  The pipeline itself never needs this — only `make agents` does."
        )

    messages = ([{"role": "system", "content": system}] if system else []) + [
        {"role": "user", "content": prompt}
    ]
    body: dict[str, Any] = {"model": model or DEFAULT_MODEL, "messages": messages}
    if schema is not None:
        body["response_format"] = {
            "type": "json_schema",
            "json_schema": {"name": "result", "strict": True, "schema": schema},
        }

    req = urllib.request.Request(
        API_URL,
        data=json.dumps(body).encode(),
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
            # OpenRouter asks for these so free-tier usage is attributable.
            "HTTP-Referer": "https://github.com/ujjwalgupta983/assignment-turgon",
            "X-Title": "assignment-turgon",
        },
    )

    # Retry on 429 only. The free tier draws on a shared upstream pool, so a
    # rate-limit is routine rather than exceptional — the second real run of this
    # agent hit one. Everything else fails immediately: retrying a 400 just makes
    # the same mistake more slowly.
    started = time.monotonic()
    payload = None
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                payload = json.loads(resp.read())
            break
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")[:400]
            if exc.code == 429 and attempt < 3:
                wait = 5 * (attempt + 1)
                log.warning("rate limited by the free tier; retrying in %ds", wait)
                time.sleep(wait)
                continue
            raise LLMUnavailable(f"OpenRouter returned {exc.code}: {detail}") from exc
        except urllib.error.URLError as exc:
            raise LLMUnavailable(f"could not reach OpenRouter: {exc.reason}") from exc
    if payload is None:
        raise LLMUnavailable("rate limited after 4 attempts")
    elapsed = time.monotonic() - started

    if "choices" not in payload:
        raise LLMUnavailable(f"unexpected response shape: {str(payload)[:300]}")

    usage = payload.get("usage") or {}
    return Completion(
        text=payload["choices"][0]["message"]["content"] or "",
        model=payload.get("model", body["model"]),
        prompt_tokens=usage.get("prompt_tokens", 0),
        completion_tokens=usage.get("completion_tokens", 0),
        seconds=elapsed,
    )


def extract_json(text: str) -> Any:
    """Pull a JSON document out of a reply that may be wrapped in prose or fences.

    Small models frequently ignore "respond with JSON only" and wrap the answer in
    ```json fences or a sentence of preamble. That is a fact about the tier we
    chose, not a defect to be surprised by — so the parsing is defensive rather
    than the prompt being sterner.
    """
    text = text.strip()
    if text.startswith("```"):
        text = text.split("```")[1]
        if text.lstrip().startswith("json"):
            text = text.lstrip()[4:]
    text = text.strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    # Fall back to the outermost JSON value in the reply. Order matters: try
    # whichever bracket appears FIRST, not objects-or-arrays in a fixed order.
    # Checking '[' first would pull the inner array out of
    #   Here you go: {"mappings": [ ... ]} hope that helps
    # and silently return a list where the caller expects the object.
    candidates = [(text.find(o), o, c) for o, c in (("{", "}"), ("[", "]")) if text.find(o) != -1]
    for _, opener, closer in sorted(candidates):
        i, j = text.find(opener), text.rfind(closer)
        if j > i:
            try:
                return json.loads(text[i : j + 1])
            except json.JSONDecodeError:
                continue
    raise ValueError(f"no JSON found in reply: {text[:200]}")
