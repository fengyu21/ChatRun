"""Pure-DB transaction observer protocols and report publication callback types."""

from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncConnection


class TransactionEventObserver(Protocol):
    def on_event(self, run: Mapping[str, Any], event: dict[str, Any]) -> None: ...

    async def after_commit(self) -> None: ...


class TransactionEventHook(Protocol):
    def begin(self, db: AsyncConnection) -> TransactionEventObserver | None: ...


ReportPreflight = Callable[[list[Any]], Awaitable[None]]
ReportPublisher = Callable[[AsyncConnection, Mapping[str, Any]], Awaitable[None]]
