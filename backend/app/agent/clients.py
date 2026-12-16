from collections.abc import AsyncIterator
from typing import Protocol

from app.contracts import ModelDelta, ModelRequest, ModelResponse


class ModelClient(Protocol):
    def stream(self, request: ModelRequest) -> AsyncIterator[ModelDelta | ModelResponse]: ...
