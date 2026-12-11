"""vLLM engine adapter.

Uses vLLM's async engine (`AsyncLLMEngine`, which recent releases back with the V1
`AsyncLLM`) so tokens stream as they are produced and an abandoned request can be aborted.
The prompt is passed as raw text: no chat template is applied.

Options from the replica command line:

    --engine-arg key=value    -> vllm.AsyncEngineArgs(model=<model>, key=value, ...)
                                 e.g. gpu_memory_utilization=0.85 max_model_len=8192
                                      tensor_parallel_size=2 dtype=bfloat16 enforce_eager=true
    --sampling-arg key=value  -> vllm.SamplingParams(max_tokens=<request>, key=value, ...)
                                 e.g. temperature=0 top_p=0.95

GPU selection is inherited from the process environment (CUDA_VISIBLE_DEVICES), which the
worker passes through with --replica-env.
"""

import importlib

from .async_bridge import AsyncStreamingEngine, Step
from .base import EngineUnavailable, RequestError, short_message


class VllmEngine(AsyncStreamingEngine):
    name = "vllm"

    def __init__(self, engine_args=None, sampling_args=None):
        super().__init__(engine_args, sampling_args)
        self._vllm = None
        self._engine = None
        self._invalid_request_errors = (ValueError,)
        self._rejected_request_errors = ()
        self._generation_errors = ()

    def load(self, model):
        try:
            import vllm
        except ImportError as error:
            raise EngineUnavailable(f"vLLM is not installed: {error}") from error
        self._vllm = vllm
        # Older versions use ValueError; newer releases expose typed request errors.
        # Resolve them lazily so selecting the fixture engine never imports vLLM.
        self._invalid_request_errors = (ValueError,) + _error_types(
            "vllm.exceptions", "VLLMClientError")
        self._rejected_request_errors = _error_types(
            "vllm.exceptions", "QueueOverflowError", "MaxQueuedTokensError")
        self._generation_errors = (
            _error_types("vllm.exceptions", "GenerationError")
            + _error_types("vllm.v1.engine.exceptions", "EngineGenerateError"))
        if "max_tokens" in self.sampling_args:
            raise ValueError("max_tokens is set per request, not as a sampling arg")
        super().load(model)

    async def aload(self, model):
        args = self._vllm.AsyncEngineArgs(model=model, **self.engine_args)
        # Built on the engine loop so background output handlers bind to it.
        self._engine = self._vllm.AsyncLLMEngine.from_engine_args(args)

    async def astream(self, request_id, prompt, max_tokens):
        try:
            try:
                params = self._vllm.SamplingParams(max_tokens=max_tokens, **self.sampling_args)
            except TypeError as error:
                raise RequestError("invalid_request", short_message(error)) from None
            outputs = self._engine.generate(prompt, params, request_id)
            sent = 0
            async for output in outputs:
                completion = output.outputs[0]
                # Default output kind is cumulative: text and token_ids grow each step.
                text = completion.text
                delta, sent = text[sent:], len(text)
                yield Step(
                    text=delta,
                    prompt_tokens=len(output.prompt_token_ids or ()),
                    completion_tokens=len(completion.token_ids),
                    finish_reason=completion.finish_reason if output.finished else None,
                )
        except self._invalid_request_errors as error:
            raise RequestError("invalid_request", short_message(error)) from None
        except self._rejected_request_errors as error:
            raise RequestError("engine_busy", short_message(error)) from None
        except self._generation_errors as error:
            raise RequestError("generation_failed", short_message(error)) from None

    async def aabort(self, request_id):
        if self._engine is not None:
            await self._engine.abort(request_id)

    async def ashutdown(self):
        shutdown = getattr(self._engine, "shutdown", None)
        if shutdown is not None:
            shutdown()


def _error_types(module_name, *names):
    """Optional exception exports differ between vLLM versions."""
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as error:
        if error.name and (module_name == error.name or module_name.startswith(error.name + ".")):
            return ()
        raise
    return tuple(getattr(module, name) for name in names if hasattr(module, name))
