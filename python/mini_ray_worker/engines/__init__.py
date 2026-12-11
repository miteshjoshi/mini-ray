"""Engine registry for replica processes.

Adding an engine (for example SGLang):

1. Create engines/sglang_engine.py with a class implementing the interface in base.py.
   Engines with an asyncio streaming API should subclass async_bridge.AsyncStreamingEngine
   and implement aload / astream / aabort / ashutdown, as vllm_engine.py does.
2. Add one line to ENGINES below.
3. Start replicas with `--engine sglang`.

Engine modules are imported only when selected, so a replica host needs only the library
of the engine it actually runs.
"""

import importlib

from .base import Engine, EngineUnavailable, Finish, RequestError, parse_options

ENGINES = {
    "fixture": ("fixture", "FixtureEngine"),
    "vllm": ("vllm_engine", "VllmEngine"),
}


def create_engine(name, engine_args=None, sampling_args=None):
    try:
        module_name, class_name = ENGINES[name]
    except KeyError:
        known = ", ".join(sorted(ENGINES))
        raise ValueError(f"unknown engine {name!r}; known engines: {known}") from None
    module = importlib.import_module(f".{module_name}", __name__)
    return getattr(module, class_name)(engine_args, sampling_args)


__all__ = ["ENGINES", "Engine", "EngineUnavailable", "Finish", "RequestError",
           "create_engine", "parse_options"]
