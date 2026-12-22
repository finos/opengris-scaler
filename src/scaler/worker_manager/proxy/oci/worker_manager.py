import logging
import math

from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig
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
from scaler.worker_manager.proxy.oci.worker import create_oci_worker
from scaler.worker_manager.proxy.worker_process import WorkerProcess
from scaler.worker_manager.runner import WorkerManagerRunner
from scaler.worker_manager.unit_controller import ProvisionerUnitController

logger = logging.getLogger(__name__)


class OCIJobWorkerProvisioner(UnitProvisioner):
    def __init__(self, config: OCIJobWorkerManagerConfig, max_units: int, children_address: AddressConfig) -> None:
        self._children_address = children_address
        self._max_units = max_units
        self._config = config
        self._base_concurrency = config.max_concurrent_jobs
        self._capabilities = config.worker_config.per_worker_capabilities

    async def create_unit(self, unit_id: str) -> UnitHandle:
        config = self._config
        container_instance_config = config.container_instance_config
        assert (
            container_instance_config.compartment_id is not None
            and container_instance_config.availability_domain is not None
            and container_instance_config.subnet_id is not None
            and container_instance_config.container_image is not None
            and config.object_storage_namespace is not None
            and config.object_storage_bucket is not None
        )
        worker = create_oci_worker(
            name=f"oci-job-{unit_id}",
            address=config.worker_manager_config.effective_advertised_scheduler_address,
            object_storage_address=config.worker_manager_config.object_storage_address,
            worker_manager_id=config.worker_manager_config.worker_manager_id,
            worker_manager_address=self._children_address,
            unit_id=unit_id,
            otel_relay=config.worker_manager_config.otel_relay and accepts_relayed_otel_batches(),
            otel_endpoint=config.worker_manager_config.otel_advertised_endpoint,
            compartment_id=container_instance_config.compartment_id,
            availability_domain=container_instance_config.availability_domain,
            subnet_id=container_instance_config.subnet_id,
            container_image=container_instance_config.container_image,
            oci_region=container_instance_config.oci_region,
            object_storage_namespace=config.object_storage_namespace,
            object_storage_bucket=config.object_storage_bucket,
            object_storage_prefix=config.object_storage_prefix,
            instance_shape=container_instance_config.instance_shape,
            instance_ocpus=config.instance_ocpus,
            instance_memory_gb=config.instance_memory_gb,
            capabilities=self._capabilities,
            base_concurrency=self._base_concurrency,
            heartbeat_interval_seconds=config.worker_config.heartbeat_interval_seconds,
            death_timeout_seconds=config.worker_config.death_timeout_seconds,
            task_queue_size=config.worker_config.per_worker_task_queue_size,
            io_threads=config.worker_config.io_threads,
            event_loop=config.worker_config.event_loop,
            job_timeout_seconds=config.job_timeout_seconds,
            oci_profile=container_instance_config.oci_profile,
            auth_type=container_instance_config.auth_type,
        )
        worker.start()
        logger.info(f"started OCI worker process {worker.name!r}")
        return worker

    async def destroy_unit(self, handle: UnitHandle) -> None:
        assert isinstance(handle, WorkerProcess)
        await stop_local_process(handle)
        logger.info(f"stopped OCI worker process {handle.name!r}")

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


class OCIJobWorkerManager:
    def __init__(self, config: OCIJobWorkerManagerConfig) -> None:
        self._config = config

    def run(self) -> None:
        config = self._config
        logger.info(
            f"Starting OCI Worker Manager\n"
            f"  Scheduler: {config.worker_manager_config.scheduler_address}\n"
            f"  Compartment: {config.container_instance_config.compartment_id}\n"
            f"  Region: {config.container_instance_config.oci_region}\n"
            f"  Object Storage: oci://{config.object_storage_bucket}/{config.object_storage_prefix}\n"
            f"  Container Image: {config.container_instance_config.container_image}\n"
            f"  Max Concurrent Jobs: {config.max_concurrent_jobs}\n"
            f"  Job Timeout: {config.job_timeout_seconds}s"
        )
        mtc = config.worker_manager_config.max_task_concurrency
        max_units = math.ceil(mtc / config.max_concurrent_jobs) if mtc != -1 else -1
        runner = WorkerManagerRunner(
            name="worker_manager_oci_job",
            worker_manager_config=config.worker_manager_config,
            heartbeat_interval_seconds=config.worker_config.heartbeat_interval_seconds,
            create_unit_controller=lambda children_address: ProvisionerUnitController(
                OCIJobWorkerProvisioner(config, max_units, children_address),
                config.worker_config.per_worker_capabilities,
                config.worker_manager_config,
            ),
            children_address=local_children_address(config.worker_manager_config),
            io_threads=config.worker_config.io_threads,
            otel_relay=config.worker_manager_config.otel_relay,
        )
        runner.run()
