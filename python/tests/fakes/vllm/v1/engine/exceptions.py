from vllm.exceptions import VLLMServerError


class EngineGenerateError(VLLMServerError):
    """Recoverable per-request failure."""


class EngineDeadError(VLLMServerError):
    """Unrecoverable engine failure."""
