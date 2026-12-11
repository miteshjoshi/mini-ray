"""Relevant vLLM hierarchy; these errors are not ValueError subclasses."""


class VLLMError(Exception):
    pass


class VLLMClientError(VLLMError):
    pass


class VLLMValidationError(VLLMClientError):
    pass


class VLLMServerError(VLLMError):
    pass


class GenerationError(VLLMServerError):
    pass


class GracefulHTTPError(VLLMError):
    pass


class QueueOverflowError(GracefulHTTPError):
    pass


class MaxQueuedTokensError(GracefulHTTPError):
    pass


class EngineFaultedError(GracefulHTTPError):
    pass
