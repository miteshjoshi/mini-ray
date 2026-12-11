"""Deterministic echo engine for tests and local development. It does not run a model.

Each prompt word becomes one chunk (and one token). Fault-injection prompts, tests only:

    "!fail ..."   per-request failure
    "!crash ..."  process exits after emitting one chunk
    "!hang ..."   stops responding mid-request
    "!fatal ..."  engine raises a fatal error
"""

import os
import time

from .base import Engine, Finish, RequestError


class FixtureEngine(Engine):
    name = "fixture"

    def __init__(self, engine_args=None, sampling_args=None):
        super().__init__(engine_args, sampling_args)
        self.load_seconds = float(self.engine_args.get("load_seconds", 0.0))
        self.token_delay = float(self.engine_args.get("token_delay", 0.0))
        self.model = None

    def load(self, model):
        time.sleep(self.load_seconds)
        self.model = model

    def generate(self, request_id, prompt, max_tokens):
        words = prompt.split()
        command = words[0] if words else ""
        if command == "!fail":
            raise RequestError("fixture_request_failure", "fixture rejected this request")
        if command == "!fatal":
            raise RuntimeError("fixture engine fault")
        emitted = words[:max_tokens]
        for index, word in enumerate(emitted):
            if self.token_delay:
                time.sleep(self.token_delay)
            yield word if index == 0 else " " + word
            if command == "!crash":
                os._exit(3)
            if command == "!hang":
                time.sleep(3600)
        reason = "length" if len(words) > max_tokens else "stop"
        return Finish(reason, len(words), len(emitted))
