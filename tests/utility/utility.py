import logging
import time
import unittest
from datetime import timedelta
from typing import Callable, NoReturn, Optional

from scaler.config.types.address import AddressConfig
from scaler.io.network_backends import get_network_backend_from_env
from scaler.io.utility import generate_identity_from_name
from scaler.protocol.capnp import BaseMessage, StateScheduler

# how long a test waits for a new cluster's workers to have an initialized processor
CLUSTER_READY_TIMEOUT_SECONDS = 60

# Global variable to test preload functionality
PRELOAD_VALUE: Optional[str] = None


def logging_test_name(obj: unittest.TestCase) -> None:
    logging.info(f"{obj.__class__.__name__}:{obj._testMethodName} ==============================================")


def setup_global_value(value: str = "default") -> None:
    """Preload function that sets a global variable"""
    global PRELOAD_VALUE
    PRELOAD_VALUE = value
    logging.info(f"Preload set PRELOAD_VALUE to: {value}")


def get_global_value() -> Optional[str]:
    """Function to be called by tasks to retrieve the preloaded value"""
    return PRELOAD_VALUE


def failing_preload() -> NoReturn:
    """Preload function that always fails"""
    raise ValueError("Intentional preload failure for testing")


def wait_until_workers_ready(monitor_address: str, n_workers: int, timeout_seconds: float) -> None:
    """Blocks until n_workers workers each have an initialized processor, as the scheduler's monitor reports."""
    ready_workers = 0

    def is_reached(state: StateScheduler) -> bool:
        nonlocal ready_workers
        ready_workers = sum(
            any(processor.initialized for processor in worker.processorStatuses)
            for worker in state.workerManager.workers
        )
        return ready_workers >= n_workers

    _watch_scheduler_state(monitor_address, is_reached, timeout_seconds)
    if ready_workers < n_workers:
        raise TimeoutError(f"{ready_workers} of {n_workers} workers ready after {timeout_seconds} seconds")


def wait_until_a_worker_holds_tasks(monitor_address: str, n_tasks: int, timeout_seconds: float) -> None:
    """Blocks until one worker holds n_tasks tasks sent by the scheduler, as the scheduler's monitor reports."""
    most_held_tasks = 0

    def is_reached(state: StateScheduler) -> bool:
        nonlocal most_held_tasks
        most_held_tasks = max((worker.sent for worker in state.workerManager.workers), default=0)
        return most_held_tasks >= n_tasks

    _watch_scheduler_state(monitor_address, is_reached, timeout_seconds)
    if most_held_tasks < n_tasks:
        raise TimeoutError(
            f"the busiest worker holds {most_held_tasks} of {n_tasks} tasks after {timeout_seconds} seconds"
        )


def _watch_scheduler_state(
    monitor_address: str, is_reached: Callable[[StateScheduler], bool], timeout_seconds: float
) -> None:
    """Feeds each state the scheduler's monitor reports to is_reached, until it returns True or the timeout passes."""
    deadline = time.monotonic() + timeout_seconds

    def on_message(message: BaseMessage) -> None:
        if not isinstance(message, StateScheduler):
            return

        if is_reached(message) or time.monotonic() > deadline:
            subscriber.destroy()

    backend = get_network_backend_from_env()
    try:
        subscriber = backend.create_sync_subscriber(
            identity=generate_identity_from_name("test|readiness"),
            address=AddressConfig.from_string(monitor_address),
            callback=on_message,
            timeout=timedelta(seconds=timeout_seconds),  # the scheduler stopped reporting
        )
        subscriber.run()
    finally:
        backend.destroy()
