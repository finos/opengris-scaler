import logging

from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.types.address import AddressConfig
from scaler.utility.otel import accepts_relayed_otel_batches, inject_trace_context
from scaler.worker.worker import Worker
from scaler.worker_manager.local_process import (
    LOCAL_PROCESS_DRAIN_DEADLINE_MARGIN_SECONDS,
    LOCAL_PROCESS_STARTUP_TIMEOUT_SECONDS,
    check_local_process_liveness,
    local_children_address,
    stop_local_process,
)
from scaler.worker_manager.mixins import UnitHandle, UnitLiveness, UnitProvisioner
from scaler.worker_manager.runner import WorkerManagerRunner
from scaler.worker_manager.unit_controller import ProvisionerUnitController

logger = logging.getLogger(__name__)


class NativeWorkerProvisioner(UnitProvisioner):
    def __init__(self, config: NativeWorkerManagerConfig, children_address: AddressConfig) -> None:
        self._children_address = children_address
        self._advertised_scheduler_address = config.worker_manager_config.effective_advertised_scheduler_address
        self._object_storage_address = config.worker_manager_config.object_storage_address
        self._capabilities = config.worker_config.per_worker_capabilities
        self._worker_manager_id = config.worker_manager_config.worker_manager_id
        self._io_threads = config.worker_config.io_threads
        self._task_queue_size = config.worker_config.per_worker_task_queue_size
        self._max_task_concurrency = config.worker_manager_config.max_task_concurrency
        self._heartbeat_interval_seconds = config.worker_config.heartbeat_interval_seconds
        self._death_timeout_seconds = config.worker_config.death_timeout_seconds
        self._garbage_collect_interval_seconds = config.worker_config.garbage_collect_interval_seconds
        self._trim_memory_threshold_bytes = config.worker_config.trim_memory_threshold_bytes
        self._hard_processor_suspend = config.worker_config.hard_processor_suspend
        self._otel_relay = config.worker_manager_config.otel_relay
        self._otel_advertised_endpoint = config.worker_manager_config.otel_advertised_endpoint
        self._event_loop = config.worker_config.event_loop
        self._preload = config.worker_config.preload
        self._logging_paths = config.logging_config.paths
        self._logging_level = config.logging_config.level
        self._security_config = config.security

        self._worker_id_prefix = config.worker_id_prefix

    def _create_worker(self, unit_id: str) -> Worker:
        return Worker(
            name=f"{self._worker_id_prefix}|{unit_id}",
            address=self._advertised_scheduler_address,
            object_storage_address=self._object_storage_address,
            preload=self._preload,
            capabilities=self._capabilities,
            io_threads=self._io_threads,
            task_queue_size=self._task_queue_size,
            heartbeat_interval_seconds=self._heartbeat_interval_seconds,
            death_timeout_seconds=self._death_timeout_seconds,
            garbage_collect_interval_seconds=self._garbage_collect_interval_seconds,
            trim_memory_threshold_bytes=self._trim_memory_threshold_bytes,
            hard_processor_suspend=self._hard_processor_suspend,
            otel_relay=self._otel_relay and accepts_relayed_otel_batches(),
            otel_endpoint=self._otel_advertised_endpoint,
            event_loop=self._event_loop,
            logging_paths=self._logging_paths,
            logging_level=self._logging_level,
            worker_manager_id=self._worker_manager_id,
            worker_manager_address=self._children_address,
            unit_id=unit_id,
            trace_context=inject_trace_context(),  # the create_unit span, current while create_unit runs
            security_config=self._security_config,
        )

    async def create_unit(self, unit_id: str) -> UnitHandle:
        worker = self._create_worker(unit_id)
        worker.start()
        logger.info(f"started native worker {worker.identity!r}")
        return worker

    async def destroy_unit(self, handle: UnitHandle) -> None:
        assert isinstance(handle, Worker)
        await stop_local_process(handle)
        logger.info(f"stopped native worker {handle.identity!r}")

    def check_unit_liveness(self, handle: UnitHandle) -> UnitLiveness:
        assert isinstance(handle, Worker)
        return check_local_process_liveness(handle)

    def max_units(self) -> int:
        return self._max_task_concurrency

    def task_concurrency_per_unit(self) -> int:
        return 1

    def startup_timeout_seconds(self) -> int:
        return LOCAL_PROCESS_STARTUP_TIMEOUT_SECONDS

    def drain_deadline_margin_seconds(self) -> int:
        return LOCAL_PROCESS_DRAIN_DEADLINE_MARGIN_SECONDS


class NativeWorkerManager:
    def __init__(self, config: NativeWorkerManagerConfig) -> None:
        self._config = config

    @property
    def config(self) -> NativeWorkerManagerConfig:
        return self._config

    def run(self) -> None:
        runner = WorkerManagerRunner(
            name="worker_manager_native",
            worker_manager_config=self._config.worker_manager_config,
            heartbeat_interval_seconds=self._config.worker_config.heartbeat_interval_seconds,
            create_unit_controller=lambda children_address: ProvisionerUnitController(
                NativeWorkerProvisioner(self._config, children_address),
                self._config.worker_config.per_worker_capabilities,
                self._config.worker_manager_config,
            ),
            children_address=local_children_address(self._config.worker_manager_config),
            io_threads=self._config.worker_config.io_threads,
            otel_relay=self._config.worker_manager_config.otel_relay,
            security_config=self._config.security,
            parent_address=self._config.parent_address,
            unit_id=self._config.unit_id,
            ready_file=self._config.ready_file,
        )
        runner.run()
