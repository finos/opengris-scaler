import io
import logging

from typing_extensions import override

from scaler.io.mixins import SyncConnector
from scaler.io.ymq import SocketStopRequestedError
from scaler.protocol.capnp import TaskLog
from scaler.utility.identifiers import TaskID

logger = logging.getLogger(__name__)


class StreamingBuffer(io.TextIOBase):
    """A custom IO buffer that sends content as it's written."""

    def __init__(self, task_id: TaskID, log_type: TaskLog.LogType, connector_agent: SyncConnector) -> None:
        super().__init__()
        self._task_id = task_id
        self._log_type = log_type
        self._connector_agent = connector_agent

    @override
    def write(self, content: str) -> int:
        if self.closed:
            return 0

        if content:
            try:
                self._connector_agent.send(TaskLog(taskId=self._task_id, logType=self._log_type, content=content))
            except SocketStopRequestedError as e:
                # the processor is stopping and destroyed its connectors; routine, as in run_detached
                logger.debug(f"Failed to send stream content: {e!r}")
            except Exception as e:
                logger.warning(f"Failed to send stream content: {e}")

        return 0
