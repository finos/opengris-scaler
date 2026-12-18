import asyncio
import concurrent.futures
import logging
from typing import Any, Awaitable, Callable, Concatenate, Optional, ParamSpec, TypeVar, Union

from scaler.config.common.security import SecurityConfig
from scaler.io.ymq import (
    ConnectionLostError,
    ConnectorSocketClosedByRemoteEndError,
    SocketStopRequestedError,
    TLSConfig,
)

logger = logging.getLogger(__name__)

P = ParamSpec("P")
T = TypeVar("T")


async def call_async(
    func: Callable[Concatenate[Callable[[Union[T, BaseException]], None], P], None], *args: P.args, **kwargs: P.kwargs
) -> T:
    return await start_async(func, *args, **kwargs)


def start_async(
    func: Callable[Concatenate[Callable[[Union[T, BaseException]], None], P], None], *args: P.args, **kwargs: P.kwargs
) -> asyncio.Future[T]:
    """Start the native operation, returning a future that its callback resolves on the running event loop."""

    loop = asyncio.get_running_loop()
    future: asyncio.Future[T] = loop.create_future()

    def callback(result: Union[T, BaseException]) -> None:
        if loop.is_closed():
            return

        if isinstance(result, BaseException):
            loop.call_soon_threadsafe(_safe_set_exception, future, result)
        else:
            loop.call_soon_threadsafe(_safe_set_result, future, result)

    func(callback, *args, **kwargs)
    return future


def call_sync(
    func: Callable[Concatenate[Callable[[Union[T, BaseException]], None], P], None],
    timeout: Optional[float],
    *args: P.args,
    **kwargs: P.kwargs,
) -> T:
    future: concurrent.futures.Future[T] = concurrent.futures.Future()

    def callback(result: Union[T, BaseException]) -> None:
        if future.done():
            return

        if isinstance(result, BaseException):
            future.set_exception(result)
        else:
            future.set_result(result)

    func(callback, *args, **kwargs)
    return future.result(timeout)


def run_detached(
    awaitable: Awaitable[T], description: str, on_done_callback: Optional[Callable[[asyncio.Task[T]], None]] = None
) -> asyncio.Task[T]:
    """Schedule an awaitable on the running event loop without waiting for its completion.

    This turns an otherwise blocking asyncio operation into a fire-and-forget one.

    Failures are logged instead of being propagated, as the caller does not wait for the result.

    If provided, `on_done_callback` is called with the completed task once it finishes, including
    when it is cancelled. It is typically used to remove the task from the caller's pending set.

    The returned task must be kept referenced by the caller until completion, as asyncio only keeps weak references to
    running tasks. Callers are also responsible for cancelling it on teardown.
    """

    task = asyncio.ensure_future(awaitable)

    def on_done(completed: asyncio.Task[T]) -> None:
        if on_done_callback is not None:
            on_done_callback(completed)

        if completed.cancelled():
            return

        exception = completed.exception()
        if exception is None:
            return

        if isinstance(
            exception, (ConnectionLostError, ConnectorSocketClosedByRemoteEndError, SocketStopRequestedError)
        ):
            # The peer left, the connection dropped, or our own socket closed during teardown. Routine, and the reason
            # this send is fire-and-forget in the first place.
            logger.debug(f"{description}: detached operation failed: {exception!r}")
        else:
            # Nobody is waiting on this send, so this callback is the only place the failure can surface.
            # Anything that is not a peer going away is a bug, and must not be invisible at default levels.
            logger.warning(f"{description}: detached operation failed: {exception!r}", exc_info=exception)

    task.add_done_callback(on_done)

    return task


def _safe_set_result(future: asyncio.Future[T], result: T) -> None:
    if future.done():
        return
    future.set_result(result)


def _safe_set_exception(future: asyncio.Future[Any], exc: BaseException) -> None:
    if future.done():
        return
    future.set_exception(exc)
    # A kept receive can fail with no caller left, as when its socket closes. Mark the exception as read now, as the
    # loop may stop before a done callback runs. A caller that does await the future still gets it.
    future.exception()


def to_tls_config(security_config: Optional[SecurityConfig]) -> Optional[TLSConfig]:
    """Convert a Scaler ``SecurityConfig`` into a YMQ ``TLSConfig``."""

    if security_config is None or security_config.tls_cert is None or security_config.tls_key is None:
        return None

    return TLSConfig(cert_chain=security_config.tls_cert, private_key=security_config.tls_key)
