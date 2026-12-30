import asyncio
import base64
import functools
import logging
import math
import uuid
from typing import Any, Optional

import oci

from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig
from scaler.config.types.address import AddressConfig
from scaler.config.types.oci_auth_type import OCIAuthType
from scaler.worker_manager.cloud.child_command import (
    CHILD_DRAIN_TIMEOUT_MARGIN_SECONDS,
    check_unit_requirements_support_otel,
    child_link_arguments,
    load_requirements_content,
    unit_environment,
)
from scaler.worker_manager.mixins import UnitHandle, UnitLiveness, UnitProvisioner
from scaler.worker_manager.runner import WorkerManagerRunner
from scaler.worker_manager.unit_controller import ProvisionerUnitController

logger = logging.getLogger(__name__)


class OCIInstanceWorkerProvisioner(UnitProvisioner):
    """One unit is one OCI Container Instance."""

    def __init__(
        self, config: OCIInstanceWorkerManagerConfig, max_instances: int, children_address: AddressConfig
    ) -> None:
        self._config = config
        self._max_instances = max_instances
        self._children_address = children_address
        requirements_txt = config.python_worker_environment.requirements_txt
        check_unit_requirements_support_otel(
            load_requirements_content(requirements_txt) if requirements_txt is not None else None,
            config.worker_manager_config,
        )
        self._capabilities = config.worker_config.per_worker_capabilities
        self._container_instances_client: Any = None
        self._initialize_oci_client()

    def _initialize_oci_client(self) -> None:
        container_instance_config = self._config.container_instance_config
        if container_instance_config.auth_type == OCIAuthType.instance_principal:
            signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
            self._container_instances_client = oci.container_instances.ContainerInstanceClient(
                config={"region": container_instance_config.oci_region}, signer=signer
            )
        else:
            oci_config = oci.config.from_file(profile_name=container_instance_config.oci_profile)
            oci_config["region"] = container_instance_config.oci_region
            self._container_instances_client = oci.container_instances.ContainerInstanceClient(oci_config)

    async def create_unit(self, unit_id: str) -> UnitHandle:
        instance_id = await self._start_instance(unit_id)
        if instance_id is None:
            raise RuntimeError("OCI Container Instance was not created")
        return instance_id

    async def destroy_unit(self, handle: UnitHandle) -> None:
        assert isinstance(handle, str)
        if not await self._delete_instance(handle):
            raise RuntimeError(f"failed to delete OCI Container Instance {handle[-20:]}")
        logger.info(f"stopped OCI Container Instance {handle[-20:]}")

    def check_unit_liveness(self, handle: UnitHandle) -> UnitLiveness:
        return UnitLiveness.alive  # a lost container instance says nothing: the unit timeout catches it

    def max_units(self) -> int:
        return self._max_instances

    def task_concurrency_per_unit(self) -> int:
        return max(1, int(self._config.instance_ocpus))

    def startup_timeout_seconds(self) -> int:
        return self._config.cloud_children_config.unit_startup_timeout_seconds

    def drain_deadline_margin_seconds(self) -> int:
        return CHILD_DRAIN_TIMEOUT_MARGIN_SECONDS

    async def _start_instance(self, unit_id: str) -> Optional[str]:
        config = self._config
        container_instance_config = config.container_instance_config
        num_workers = max(1, int(config.instance_ocpus))
        worker_config = config.worker_config
        scheduler_address = str(config.worker_manager_config.effective_advertised_scheduler_address)
        requirements_txt = config.python_worker_environment.requirements_txt
        assert requirements_txt is not None and container_instance_config.container_image is not None
        requirements_content = load_requirements_content(requirements_txt)
        link_arguments = child_link_arguments(
            self._children_address,
            config.cloud_children_config,
            unit_id,
            num_workers,
            config.worker_manager_config.drain_timeout_seconds,
            config.worker_manager_config.unit_timeout_seconds,
        )

        command = f"""scaler_worker_manager native {scheduler_address!r} \
{link_arguments} \
--worker-id-prefix OCI \
--worker-manager-id {config.worker_manager_config.worker_manager_id} \
--per-worker-task-queue-size {worker_config.per_worker_task_queue_size} \
--heartbeat-interval-seconds {worker_config.heartbeat_interval_seconds} \
--garbage-collect-interval-seconds {worker_config.garbage_collect_interval_seconds} \
--death-timeout-seconds {worker_config.death_timeout_seconds} \
--trim-memory-threshold-bytes {worker_config.trim_memory_threshold_bytes} \
--event-loop {worker_config.event_loop} \
--io-threads {worker_config.io_threads}"""

        if worker_config.hard_processor_suspend:
            command += " --hard-processor-suspend"

        if not config.worker_manager_config.otel_relay:
            command += " --otel-relay false"

        object_storage_address = config.worker_manager_config.object_storage_address
        if object_storage_address is not None:
            command += f" --object-storage-address {object_storage_address}"

        capabilities_str = str(self._capabilities)
        if capabilities_str:
            command += f" --per-worker-capabilities={capabilities_str}"

        image_pull_secrets = None
        if container_instance_config.image_pull_username and container_instance_config.image_pull_password:
            registry_endpoint = container_instance_config.container_image.split("/")[0]
            image_pull_secrets = [
                oci.container_instances.models.CreateBasicImagePullSecretDetails(
                    registry_endpoint=registry_endpoint,
                    username=base64.b64encode(container_instance_config.image_pull_username.encode()).decode(),
                    password=base64.b64encode(container_instance_config.image_pull_password.encode()).decode(),
                )
            ]

        display_name = f"scaler-worker-{uuid.uuid4().hex[:8]}"
        create_details = oci.container_instances.models.CreateContainerInstanceDetails(
            compartment_id=container_instance_config.compartment_id,
            availability_domain=container_instance_config.availability_domain,
            shape=container_instance_config.instance_shape,
            shape_config=oci.container_instances.models.CreateContainerInstanceShapeConfigDetails(
                ocpus=config.instance_ocpus, memory_in_gbs=config.instance_memory_gb
            ),
            containers=[
                oci.container_instances.models.CreateContainerDetails(
                    image_url=container_instance_config.container_image,
                    display_name="scaler-container",
                    environment_variables={
                        "COMMAND": command,
                        "PYTHON_REQUIREMENTS": requirements_content,
                        "PYTHON_VERSION": config.python_worker_environment.python_version,
                        **unit_environment(config.worker_manager_config),
                    },
                )
            ],
            vnics=[
                oci.container_instances.models.CreateContainerVnicDetails(subnet_id=container_instance_config.subnet_id)
            ],
            image_pull_secrets=image_pull_secrets,
            display_name=display_name,
        )

        loop = asyncio.get_running_loop()
        try:
            response = await loop.run_in_executor(
                None,
                functools.partial(
                    self._container_instances_client.create_container_instance,
                    create_container_instance_details=create_details,
                ),
            )
        except oci.exceptions.ServiceError as exc:
            logger.error(f"OCI create_container_instance failed: {exc}")
            return None

        instance_id = response.data.id
        # The first heartbeat marks the unit active, so a handle now lets terminate destroy an instance still booting.
        logger.info(f"OCI Container Instance {instance_id[-20:]} ({display_name}) created")
        return instance_id

    async def _delete_instance(self, instance_id: str) -> bool:
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(
                None,
                functools.partial(
                    self._container_instances_client.delete_container_instance, container_instance_id=instance_id
                ),
            )
            return True
        except oci.exceptions.ServiceError as exc:
            if exc.status == 404:
                logger.warning(f"OCI Container Instance {instance_id[-20:]} not found during delete (already gone?)")
                return True
            else:
                logger.error(f"OCI delete_container_instance failed for {instance_id[-20:]}: {exc}")
        except Exception as exc:
            logger.error(f"Failed to delete OCI Container Instance {instance_id[-20:]}: {exc}")
        return False


class OCIInstanceWorkerManager:
    def __init__(self, config: OCIInstanceWorkerManagerConfig) -> None:
        workers_per_instance = max(1, int(config.instance_ocpus))
        mtc = config.worker_manager_config.max_task_concurrency
        max_instances = math.ceil(mtc / workers_per_instance) if mtc != -1 else -1
        children_address = config.worker_manager_config.children_address
        assert children_address is not None
        self._runner = WorkerManagerRunner(
            name="worker_manager_oci_instance",
            worker_manager_config=config.worker_manager_config,
            heartbeat_interval_seconds=config.worker_config.heartbeat_interval_seconds,
            create_unit_controller=lambda children_address: ProvisionerUnitController(
                OCIInstanceWorkerProvisioner(config, max_instances, children_address),
                config.worker_config.per_worker_capabilities,
                config.worker_manager_config,
            ),
            children_address=children_address,
            io_threads=config.worker_config.io_threads,
            otel_relay=config.worker_manager_config.otel_relay,
        )

    def run(self) -> None:
        self._runner.run()
