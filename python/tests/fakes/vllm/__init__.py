"""Test double for the slice of vLLM's API that engines/vllm_engine.py uses.

Not vLLM. It mimics AsyncLLMEngine's cumulative RequestOutput stream so the adapter can be
tested without a GPU. Behaviour is chosen by the prompt:

    "boom ..."      generate raises EngineDeadError (fatal)
    "too-long ..."  generate raises VLLMValidationError for an oversized prompt
    "legacy-invalid ..." raises ValueError, as older vLLM releases do
    "reject ..." / "token-limit ..." raise request admission errors
    "generation-failed ..." / "generation-error ..." raise recoverable generation errors
    "abort ..."     stream finishes with finish_reason "abort"
    "slow ..."      waits between steps (for early-close abort tests)
    anything else   echoes the words; step 2 adds two tokens at once and one step adds a token
                    with no new text, as happens mid multi-byte character

On load it writes vllm_fake_state.json (engine args, CUDA_VISIBLE_DEVICES) to the cwd.
"""

import asyncio
import json
import os
import pathlib
from dataclasses import dataclass, field
from typing import List, Optional

from .exceptions import (EngineFaultedError, GenerationError, MaxQueuedTokensError,
                         QueueOverflowError, VLLMValidationError)
from .v1.engine.exceptions import EngineDeadError, EngineGenerateError

ABORTED = []
LAST_SAMPLING = {}


class SamplingParams:
    def __init__(self, max_tokens=16, **kwargs):
        if kwargs.get("temperature", 0) < 0:
            raise VLLMValidationError("temperature must be nonnegative")
        self.max_tokens = max_tokens
        self.kwargs = kwargs
        LAST_SAMPLING.clear()
        LAST_SAMPLING.update(kwargs, max_tokens=max_tokens)


class AsyncEngineArgs:
    def __init__(self, model, **kwargs):
        self.model = model
        self.kwargs = kwargs


@dataclass
class CompletionOutput:
    text: str
    token_ids: List[int]
    finish_reason: Optional[str]


@dataclass
class RequestOutput:
    request_id: str
    prompt_token_ids: List[int]
    outputs: List[CompletionOutput] = field(default_factory=list)
    finished: bool = False


class AsyncLLMEngine:
    def __init__(self, args):
        self.args = args
        asyncio.get_running_loop()  # real engines bind background tasks to the loop
        try:
            pathlib.Path("vllm_fake_state.json").write_text(json.dumps({
                "model": args.model, "engine_args": args.kwargs,
                "cuda_visible_devices": os.environ.get("CUDA_VISIBLE_DEVICES")}))
        except OSError:
            pass

    @classmethod
    def from_engine_args(cls, args):
        if args.kwargs.get("fail_load"):
            raise RuntimeError("CUDA out of memory (fake)")
        return cls(args)

    async def generate(self, prompt, params, request_id):
        words = prompt.split()
        command = words[0] if words else ""
        if command == "boom":
            raise EngineDeadError("engine core died (fake)")
        if command == "too-long":
            raise VLLMValidationError("The decoder prompt is longer than the maximum model length")
        if command == "legacy-invalid":
            raise ValueError("The decoder prompt is longer than the maximum model length")
        if command == "reject":
            raise QueueOverflowError("engine request queue is full")
        if command == "token-limit":
            raise MaxQueuedTokensError("engine token queue is full")
        if command == "generation-failed":
            raise EngineGenerateError("this generation failed")
        if command == "generation-error":
            raise GenerationError("this request failed")
        if command == "engine-faulted":
            raise EngineFaultedError("engine requires recovery")
        prompt_ids = list(range(len(words)))
        target = words[:params.max_tokens]
        reason = "length" if len(words) > params.max_tokens else "stop"
        visible, ids, held = [], [], []
        step = 0
        while len(ids) < len(target) or held:
            step += 1
            if command == "slow":
                await asyncio.sleep(0.05)
            if command == "abort" and step == 2:
                yield RequestOutput(request_id, prompt_ids,
                                    [CompletionOutput(" ".join(visible), list(ids), "abort")],
                                    True)
                return
            visible.extend(held)
            held = []
            for _ in range(2 if step == 2 else 1):
                if len(ids) < len(target):
                    word = target[len(ids)]
                    ids.append(len(ids))
                    # Step 3: the token exists but its text is not decodable yet.
                    (held if step == 3 else visible).append(word)
            done = len(ids) == len(target) and not held
            yield RequestOutput(request_id, prompt_ids,
                                [CompletionOutput(" ".join(visible), list(ids),
                                                  reason if done else None)], done)
            await asyncio.sleep(0)

    async def abort(self, request_id):
        ABORTED.append(request_id)

    def shutdown(self):
        pass
