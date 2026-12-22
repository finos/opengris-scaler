import logging
import math

from scaler.config.section.aws_batch_worker_manager import AWSBatchWorkerManagerConfig
from scaler.config.types.address import AddressConfig
from scaler.utility.otel import accepts_relayed_otel_batches
from scaler.worker_manager.local_process import (
    LOCAL_PROCESS_DRAIN_DEADLINE_MARGIN_SECONDS,
    LOCAL_PROCESS_STARTUP_TIMEOUT_SECONDS,
    check_local_process_liveness,
    local_children_address,
    stop_local_process,
)
from scaler.worker_manager.mixins import UnitHandle, UnitLiveness, UnitProvisioner
from scaler.worker_manager.proxy.aws_batch.worker import create_aws_batch_worker
from scaler.worker_manager.proxy.worker_process import WorkerProcess
from scaler.worker_manager.runner import WorkerManagerRunner
from scaler.worker_manager.unit_controller import ProvisionerUnitController

logger = logging.getLogger(__name__)


class AWSBatchWorkerProvisioner(UnitProvisioner):
    def __init__(self, config: AWSBatchWorkerManagerConfig, max_units: int, children_address: AddressConfig) -> None:
        self._children_address = children_address
        self._max_units = max_units
        self._config = config
        self._base_concurrency = config.max_concurrent_jobs
        self._capabilities = config.worker_config.per_worker_capabilities

    async def create_unit(self, unit_id: str) -> UnitHandle:
        config = self._config
        worker = create_aws_batch_worker(
            name=config.name,
            address=config.worker_manager_config.effective_advertised_scheduler_address,
            object_storage_address=config.worker_manager_config.object_storage_address,
            job_queue=config.job_queue,
            job_definition=config.job_definition,
            aws_region=config.aws_region,
            s3_bucket=config.s3_bucket,
            s3_prefix=config.s3_prefix,
            capabilities=self._capabilities,
            base_concurrency=self._base_concurrency,
            heartbeat_interval_seconds=config.worker_config.heartbeat_interval_seconds,
            death_timeout_seconds=config.worker_config.death_timeout_seconds,
            task_queue_size=config.worker_config.per_worker_task_queue_size,
            io_threads=config.worker_config.io_threads,
            event_loop=config.worker_config.event_loop,
            job_timeout_seconds=config.job_timeout_seconds,
            worker_manager_id=config.worker_manager_config.worker_manager_id,
            worker_manager_address=self._children_address,
            unit_id=unit_id,
            otel_relay=config.worker_manager_config.otel_relay and accepts_relayed_otel_batches(),
            otel_endpoint=config.worker_manager_config.otel_advertised_endpoint,
        )
        worker.start()
        logger.info(f"started Batch worker process {worker.name!r}")
        return worker

    async def destroy_unit(self, handle: UnitHandle) -> None:
        assert isinstance(handle, WorkerProcess)
        await stop_local_process(handle)
        logger.info(f"stopped Batch worker process {handle.name!r}")

    def check_unit_liveness(self, handle: UnitHandle) -> UnitLiveness:
        assert isinstance(handle, WorkerProcess)
        return check_local_process_liveness(handle)

    def max_units(self) -> int:
        return self._max_units

    def task_concurrency_per_unit(self) -> int:
        return self._base_concurrency

    def startup_timeout_seconds(self) -> int:
        return LOCAL_PROCESS_STARTUP_TIMEOUT_SECONDS

    def drain_deadline_margin_seconds(self) -> int:
        return LOCAL_PROCESS_DRAIN_DEADLINE_MARGIN_SECONDS


class AWSBatchWorkerManager:
    def __init__(self, config: AWSBatchWorkerManagerConfig) -> None:
        self._config = config

    def run(self) -> None:
        config = self._config
        logger.info("Starting AWS Batch Worker Manager")

        mtc = config.worker_manager_config.max_task_concurrency
        max_units = math.ceil(mtc / config.max_concurrent_jobs) if mtc != -1 else -1
        runner = WorkerManagerRunner(
            name="worker_manager_aws_batch",
            worker_manager_config=config.worker_manager_config,
            heartbeat_interval_seconds=config.worker_config.heartbeat_interval_seconds,
            create_unit_controller=lambda children_address: ProvisionerUnitController(
                AWSBatchWorkerProvisioner(config, max_units, children_address),
                config.worker_config.per_worker_capabilities,
                config.worker_manager_config,
            ),
            children_address=local_children_address(config.worker_manager_config),
            io_threads=config.worker_config.io_threads,
            otel_relay=config.worker_manager_config.otel_relay,
        )
        runner.run()
