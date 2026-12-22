import asyncio
import copy
import logging
import threading
import time
from concurrent.futures import Future, InvalidStateError
from contextlib import suppress
from typing import Any, Dict, Optional, Set, assert_never

from scaler.client.agent.agent_future import AgentFuture
from scaler.client.agent.mixins import FutureManager
from scaler.client.future import ScalerFuture
from scaler.client.serializer.mixins import Serializer
from scaler.protocol.capnp import TaskCancelConfirm, TaskCancelConfirmType, TaskResult, TaskResultType
from scaler.utility.exceptions import WorkerDiedError
from scaler.utility.identifiers import ObjectID, TaskID
from scaler.utility.metadata.profile_result import retrieve_profiling_result_from_task_result

logger = logging.getLogger(__name__)


class ClientFutureManager(FutureManager):
    def __init__(self, serializer: Serializer) -> None:
        self._lock = threading.RLock()
        self._serializer = serializer

        self._task_id_to_future: Dict[TaskID, ScalerFuture[Any]] = dict()
        self._agent_futures: Set[AgentFuture[Any]] = set()
        self._end: Optional[Exception] = None

    def add_future(self, future: Future[Any]) -> None:
        assert isinstance(future, ScalerFuture)
        future.set_running_or_notify_cancel()

        with self._lock:
            end = self.get_end()
            if end is None:
                self._task_id_to_future[future.task_id] = future
                return

        future.set_exception(end)

    def add_agent_future(self, future: AgentFuture[Any], loop: asyncio.AbstractEventLoop) -> None:
        with self._lock:
            end = self.get_end()
            if end is None:
                self._agent_futures.add(future)
                future.add_done_callback(self._agent_futures.discard)
                loop.call_soon_threadsafe(future.start)
                return

        future.end(end)

    def cancel_all_futures(self, timeout_seconds: Optional[float] = None) -> None:
        """Cancels every task, and waits at most `timeout_seconds` in total until the scheduler has confirmed that."""
        with self._lock:
            futures_to_cancel = list(self._task_id_to_future.values())

        # Actually cancelling the futures should occur without holding the future manager's lock. That's because
        # `cancel()` is blocking, and requires the manager to process result and cancel confirm messages.

        logger.info(f"canceling {len(futures_to_cancel)} task(s)")

        # All requests go out before the first wait, the newest task first: a worker that stops a task starts its next.
        for future in {future.canceled_task_id: future for future in reversed(futures_to_cancel)}.values():
            with suppress(TimeoutError):
                future.cancel(timeout=0)

        deadline = None if timeout_seconds is None else time.monotonic() + timeout_seconds
        unconfirmed_count = 0
        for future in futures_to_cancel:
            try:
                future.cancel(timeout=None if deadline is None else max(0, deadline - time.monotonic()))
            except TimeoutError:
                unconfirmed_count += 1

            # Its task may have ended in the meantime, with a result that nobody can fetch anymore.
            future.force_set_canceled()

        if unconfirmed_count > 0:
            logger.warning(f"the scheduler did not confirm {unconfirmed_count} cancel(s) in {timeout_seconds} seconds")

    def end_all_futures(self, end: Exception) -> None:
        with self._lock:
            self._end = end
            futures = list(self._task_id_to_future.values())
            agent_futures = list(self._agent_futures)
            self._task_id_to_future.clear()

        # Completing a future should occur without holding the lock, as it takes the future's own lock.

        for future in futures:
            try:
                future.set_exception(copy.copy(end))
            except InvalidStateError:
                continue  # Future got canceled

        for agent_future in agent_futures:
            agent_future.end(copy.copy(end))

    def get_end(self) -> Optional[Exception]:
        return copy.copy(self._end)

    def on_task_result(self, result: TaskResult) -> None:
        result_type = TaskResultType(result.resultType.value)
        with self._lock:
            task_id = result.taskId
            if task_id not in self._task_id_to_future:
                return

            future = self._task_id_to_future.pop(task_id)
            assert result.taskId == future.task_id

        # Setting the future's result should occur without holding the future manager's lock, so that it does not delay
        # the other tasks running on the client agent's event loop, such as the heartbeats.

        profile_result = retrieve_profiling_result_from_task_result(result)

        match result_type:
            case TaskResultType.failedWorkerDied:
                future.set_exception(
                    WorkerDiedError(f"worker died when processing task: {task_id.hex()}"), profile_result
                )

            case TaskResultType.success | TaskResultType.failed:
                future.set_result_ready(self.__get_result_object_id(result), result_type, profile_result)

            case _:
                assert_never(result_type)

    def on_task_cancel_confirm(self, cancel_confirm: TaskCancelConfirm) -> None:
        cancel_confirm_type = TaskCancelConfirmType(cancel_confirm.cancelConfirmType.value)
        with self._lock:
            task_id = cancel_confirm.taskId
            if task_id not in self._task_id_to_future:
                return

            future = self._task_id_to_future[task_id]
            assert cancel_confirm.taskId == future.task_id

            if cancel_confirm_type != TaskCancelConfirmType.cancelFailed:
                del self._task_id_to_future[task_id]

        # Completing a future should occur without holding the lock: `concurrent.futures.wait()` takes it while it holds
        # the future's own lock.

        match cancel_confirm_type:
            case TaskCancelConfirmType.canceled:
                future.set_canceled()

            case TaskCancelConfirmType.cancelNotFound:
                logger.error(f"{task_id!r}: task to cancel not found")
                future.set_canceled()

            case TaskCancelConfirmType.cancelFailed:
                logger.error(f"{task_id!r}: task cancel failed")

            case _:
                assert_never(cancel_confirm_type)

    @staticmethod
    def __get_result_object_id(result: TaskResult) -> Optional[ObjectID]:
        if len(result.results) == 1:
            result_object_id = ObjectID(result.results[0])
        elif len(result.results) == 0:
            # this will happen only if umbrella task is done
            result_object_id = None
        else:
            raise ValueError(f"{result.taskId!r}: received multiple objects for the results: {len(result.results)=}")

        return result_object_id
