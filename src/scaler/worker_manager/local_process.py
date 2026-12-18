import asyncio
import logging
import multiprocessing.process
import time

from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.types.address import AddressConfig, SocketType
from scaler.utility.exitcode import describe_exitcode
from scaler.utility.network_util import OS_PICKED_PORT
from scaler.worker_manager.mixins import UnitLiveness

logger = logging.getLogger(__name__)

# A worker process imports scaler and dials its manager in seconds; one that has not reported by now never will.
LOCAL_PROCESS_STARTUP_TIMEOUT_SECONDS = 60

# A worker process has no fleet of its own to destroy once its drain timeout passes.
LOCAL_PROCESS_DRAIN_DEADLINE_MARGIN_SECONDS = 0

# A worker tears down in about 8 seconds: 5 to notify the scheduler, 3 to stop its processors.
LOCAL_PROCESS_STOP_TIMEOUT_SECONDS = 30
LOCAL_PROCESS_EXIT_POLL_SECONDS = 0.1


def local_children_address(worker_manager_config: WorkerManagerConfig) -> AddressConfig:
    """The address a manager binds for its local worker processes: the configured one, else an OS-picked loopback port.

    TCP rather than a Unix-domain socket, because Windows runs these managers too.
    """
    if worker_manager_config.children_address is not None:
        return worker_manager_config.children_address
    return AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT)


def check_local_process_liveness(process: multiprocessing.process.BaseProcess) -> UnitLiveness:
    """A process that exited 0 ran its own shutdown. Any other end, such as a signal or a crash, is a death."""
    if process.is_alive():
        return UnitLiveness.alive
    if process.exitcode == 0:
        return UnitLiveness.exited
    return UnitLiveness.died


async def stop_local_process(process: multiprocessing.process.BaseProcess) -> None:
    """Terminate the process, kill it if it outlives the timeout, and reap it."""
    process.terminate()

    deadline = time.monotonic() + LOCAL_PROCESS_STOP_TIMEOUT_SECONDS
    while process.is_alive() and time.monotonic() < deadline:
        await asyncio.sleep(LOCAL_PROCESS_EXIT_POLL_SECONDS)

    if process.is_alive():
        logger.warning(
            f"process {process.name!r} (pid={process.pid}) outlived {LOCAL_PROCESS_STOP_TIMEOUT_SECONDS}s, killing it"
        )
        process.kill()

    process.join()
    logger.info(f"process {process.name!r} (pid={process.pid}) exited (exitcode={describe_exitcode(process.exitcode)})")
