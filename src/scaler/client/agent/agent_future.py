import asyncio
import concurrent.futures
from typing import Any, Coroutine, Optional, TypeVar

from scaler.utility.exceptions import ObjectStorageException

T = TypeVar("T")


class AgentFuture(concurrent.futures.Future[T]):
    """The future of a coroutine that runs on the event loop of the client's agent, unless the agent ends first."""

    def __init__(self, coroutine: Coroutine[Any, Any, T]) -> None:
        super().__init__()

        self._coroutine = coroutine
        self._task: Optional[asyncio.Task[T]] = None

    def start(self) -> None:
        """Runs on the agent's event loop."""
        if self.done():
            return  # the agent ended first

        self._task = asyncio.ensure_future(self._coroutine)
        self._task.add_done_callback(self.__on_task_done)

    def end(self, exception: BaseException) -> None:
        """Completes the future with what ended the agent. Runs on the agent's event loop, or instead of `start()`."""
        if self.done():
            return

        self.set_exception(exception)

        if self._task is None:
            self._coroutine.close()  # avoids a "coroutine was never awaited" warning
        else:
            self._task.cancel()

    def __on_task_done(self, task: asyncio.Task[T]) -> None:
        if self.done():
            return  # the agent ended first

        if task.cancelled():
            self.cancel()
            return

        exception = task.exception()
        if isinstance(exception, ObjectStorageException):
            return  # the loss of the object storage also ends the agent, which then completes the future

        if exception is not None:
            self.set_exception(exception)
        else:
            self.set_result(task.result())
