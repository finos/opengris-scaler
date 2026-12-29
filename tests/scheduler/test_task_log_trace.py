import logging
import unittest
from typing import List

from opentelemetry import trace
from typing_extensions import override

from scaler.config.section.scheduler import SchedulerConfig
from scaler.config.types.address import AddressConfig, SocketType
from scaler.protocol.capnp import OtelTraceContext
from scaler.scheduler.scheduler import Scheduler
from scaler.scheduler.task.task_event import BalanceCancelRequested
from scaler.utility.identifiers import TaskID
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import OS_PICKED_PORT
from tests.utility.utility import logging_test_name

HOST = "127.0.0.1"
CLIENT_TRACE_ID = 0x0123456789ABCDEF0123456789ABCDEF
CLIENT_SPAN_ID = 0x0123456789ABCDEF


class _TraceIDRecorder(logging.Handler):
    """Records the trace ID current when each record is logged, as the SDK's log handler reads it."""

    def __init__(self) -> None:
        super().__init__()
        self.trace_ids: List[int] = []

    @override
    def emit(self, record: logging.LogRecord) -> None:
        self.trace_ids.append(trace.get_current_span().get_span_context().trace_id)


class TestTaskLogTrace(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.scheduler = Scheduler(
            SchedulerConfig(
                bind_address=AddressConfig(SocketType.tcp, HOST, OS_PICKED_PORT),
                object_storage_address=AddressConfig(SocketType.tcp, HOST, OS_PICKED_PORT),
            )
        )
        self.addCleanup(self.scheduler._connector_storage.destroy)
        self.addCleanup(self.scheduler._binder_monitor.destroy)
        self.addCleanup(self.scheduler._binder.destroy)

        self.recorder = _TraceIDRecorder()
        task_logger = logging.getLogger("scaler.scheduler.controllers.task_controller")
        task_logger.addHandler(self.recorder)
        self.addCleanup(task_logger.removeHandler, self.recorder)

    async def test_a_record_the_scheduler_logs_about_a_task_carries_the_tasks_trace(self) -> None:
        """A balance cancel of a task still waiting for a worker is refused, and the refusal is logged in its trace."""
        controller = self.scheduler._task_controller
        task_id = TaskID.generate_task_id()
        traceparent = f"00-{CLIENT_TRACE_ID:032x}-{CLIENT_SPAN_ID:016x}-01"
        controller._task_state_manager.add_state_machine(
            task_id, OtelTraceContext(traceparent=traceparent, tracestate="", baggage=""), "work"
        )

        await controller._VanillaTaskController__route(BalanceCancelRequested(task_id=task_id))  # type: ignore[attr-defined]

        self.assertEqual(self.recorder.trace_ids, [CLIENT_TRACE_ID])
        self.assertFalse(trace.get_current_span().get_span_context().is_valid)  # detached once the event is handled
