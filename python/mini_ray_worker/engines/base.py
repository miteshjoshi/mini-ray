"""Engine interface for mini-ray replica processes.

An engine loads one model and streams text for one request at a time. The replica process
(replica_worker.py) owns the wire protocol; engines never see it.

    engine.load(model)
    stream = engine.generate(request_id, prompt, max_tokens)
    for chunk in stream: ...        # non-empty text chunks, in order
    finish = <StopIteration.value>  # Finish(reason, prompt_tokens, completion_tokens)
    engine.shutdown()

Chunks are text, not tokens: one chunk may carry several tokens (or arrive only after a
multi-byte character completes). Token counts come from the engine's tokenizer in Finish.

Errors: raise RequestError for a failure that affects only this request (bad prompt, prompt
too long, aborted). Any other exception is fatal and ends the replica.
"""

import json
from dataclasses import dataclass

FINISH_REASONS = ("stop", "length")


class RequestError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message or code


class EngineUnavailable(RuntimeError):
    """The engine's library is not installed or cannot run on this host."""


@dataclass(frozen=True)
class Finish:
    reason: str
    prompt_tokens: int
    completion_tokens: int


class Engine:
    name = "engine"

    def __init__(self, engine_args=None, sampling_args=None):
        self.engine_args = dict(engine_args or {})
        self.sampling_args = dict(sampling_args or {})

    def load(self, model):
        raise NotImplementedError

    def generate(self, request_id, prompt, max_tokens):
        """Generator of text chunks; its return value is a Finish."""
        raise NotImplementedError

    def shutdown(self):
        pass


def parse_options(pairs):
    """Parse repeated key=value flags. Values are JSON when they parse, otherwise strings:
    gpu_memory_utilization=0.85 -> 0.85, enforce_eager=true -> True, dtype=bfloat16 -> str."""
    options = {}
    for pair in pairs or ():
        key, separator, raw = pair.partition("=")
        if not separator or not key:
            raise ValueError(f"expected key=value, got {pair!r}")
        try:
            options[key] = json.loads(raw)
        except ValueError:
            options[key] = raw
    return options


def utf8_prefix(text, limit):
    """Bound a diagnostic by wire bytes, dropping an incomplete last character."""
    return text[:limit].encode("utf-8", errors="replace")[:limit].decode("utf-8", errors="ignore")


def short_message(error, limit=4000):
    text = f"{type(error).__name__}: {error}".strip()
    return utf8_prefix(text, limit) or type(error).__name__
