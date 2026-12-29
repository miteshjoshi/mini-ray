"""Bridge for engines with an asyncio streaming API (vLLM, SGLang).

The replica protocol loop is synchronous and serves one request at a time. Async engines
need a running event loop that outlives each request (their background output handlers live
on it), so the loop runs in a dedicated thread for the life of the replica and each request
is pumped through a queue.

Subclasses implement:

    async def aload(self, model)                          -> None
    def astream(self, request_id, prompt, max_tokens)     -> async iterator of Step
    async def aabort(self, request_id)                    -> None   (optional)
    async def ashutdown(self)                             -> None   (optional)

Each Step carries the *new* text since the previous step plus cumulative token counts;
`finish_reason` is set on the last step.
"""

import asyncio
import queue
import threading
from dataclasses import dataclass
from typing import Optional

from .base import FINISH_REASONS, Engine, Finish, RequestError

_DONE = object()


@dataclass(frozen=True)
class Step:
    text: str
    prompt_tokens: int
    completion_tokens: int
    finish_reason: Optional[str] = None


class AsyncStreamingEngine(Engine):
    def __init__(self, engine_args=None, sampling_args=None):
        super().__init__(engine_args, sampling_args)
        self._loop = None
        self._thread = None

    # Subclass hooks -------------------------------------------------------------------
    async def aload(self, model):
        raise NotImplementedError

    def astream(self, request_id, prompt, max_tokens):
        raise NotImplementedError

    async def aabort(self, request_id):
        pass

    async def ashutdown(self):
        pass

    # Engine interface -----------------------------------------------------------------
    def load(self, model):
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run_loop, args=(self._loop,), name="engine-loop",
                                        daemon=True)
        self._thread.start()
        self._run(self.aload(model))

    @staticmethod
    def _run_loop(loop):
        try:
            loop.run_forever()
        finally:
            loop.close()

    def generate(self, request_id, prompt, max_tokens):
        items = queue.Queue()

        async def pump():
            try:
                async for step in self.astream(request_id, prompt, max_tokens):
                    items.put(step)
                items.put(_DONE)
            except BaseException as error:  # noqa: BLE001 - re-raised on the caller side
                items.put(error)

        future = asyncio.run_coroutine_threadsafe(pump(), self._loop)
        finished = False
        try:
            last = None
            while True:
                item = items.get()
                if item is _DONE:
                    break
                if isinstance(item, BaseException):
                    raise item
                last = item
                if item.text:
                    yield item.text
                if item.finish_reason is not None:
                    break
            finished = True
            if last is None or last.finish_reason is None:
                raise RequestError("engine_incomplete", "engine stream ended without finishing")
            if last.finish_reason not in FINISH_REASONS:
                # vLLM reports "abort"; SGLang reports "abort" or a structured reason.
                raise RequestError(f"engine_{last.finish_reason}",
                                   f"engine finished with {last.finish_reason}")
            return Finish(last.finish_reason, last.prompt_tokens, last.completion_tokens)
        finally:
            if not finished:
                # Caller stopped early or the stream failed: free the engine's KV cache.
                try:
                    self._run(self.aabort(request_id), timeout=10)
                except Exception:  # noqa: BLE001 - best effort
                    pass
            if not future.done():
                future.cancel()

    def shutdown(self):
        if self._loop is None:
            return
        try:
            self._run(self.ashutdown(), timeout=30)
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=5)
            self._loop = None

    def _run(self, coroutine, timeout=None):
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop).result(timeout)
