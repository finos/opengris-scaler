import asyncio
import logging
import math
import shlex

import boto3

from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig
from scaler.config.types.address import AddressConfig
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


class ECSWorkerProvisioner(UnitProvisioner):
    def __init__(self, config: ECSWorkerManagerConfig, children_address: AddressConfig) -> None:
        self._children_address = children_address
        self._advertised_scheduler_address = config.worker_manager_config.effective_advertised_scheduler_address
        self._object_storage_address = config.worker_manager_config.object_storage_address
        self._capabilities = config.worker_config.per_worker_capabilities
        self._io_threads = config.worker_config.io_threads
        self._per_worker_task_queue_size = config.worker_config.per_worker_task_queue_size
        self._max_task_concurrency = config.worker_manager_config.max_task_concurrency
        self._startup_timeout_seconds = config.cloud_children_config.unit_startup_timeout_seconds
        self._max_instances = (
            math.ceil(self._max_task_concurrency / config.ecs_task_cpu) if self._max_task_concurrency != -1 else -1
        )
        self._heartbeat_interval_seconds = config.worker_config.heartbeat_interval_seconds
        self._death_timeout_seconds = config.worker_config.death_timeout_seconds
        self._garbage_collect_interval_seconds = config.worker_config.garbage_collect_interval_seconds
        self._trim_memory_threshold_bytes = config.worker_config.trim_memory_threshold_bytes
        self._hard_processor_suspend = config.worker_config.hard_processor_suspend
        self._otel_relay = config.worker_manager_config.otel_relay
        self._preload = config.worker_config.preload
        self._event_loop = config.worker_config.event_loop

        self._ecs_cluster = config.ecs_cluster
        self._ecs_task_image = config.ecs_task_image
        requirements_txt = config.python_worker_environment.requirements_txt
        assert requirements_txt is not None
        self._requirements_content = load_requirements_content(requirements_txt)
        check_unit_requirements_support_otel(self._requirements_content, config.worker_manager_config)
        self._python_version = config.python_worker_environment.python_version
        self._ecs_task_definition = config.ecs_task_definition
        self._ecs_task_cpu = config.ecs_task_cpu
        self._ecs_task_memory_gb = config.ecs_task_memory_gb
        self._ecs_subnets = config.ecs_subnets
        self._worker_manager_id = config.worker_manager_config.worker_manager_id
        self._cloud_children_config = config.cloud_children_config
        self._worker_manager_config = config.worker_manager_config
        self._drain_timeout_seconds = config.worker_manager_config.drain_timeout_seconds
        self._unit_timeout_seconds = config.worker_manager_config.unit_timeout_seconds

        aws_session = boto3.Session(
            aws_access_key_id=config.aws_access_key_id,
            aws_secret_access_key=config.aws_secret_access_key,
            region_name=config.aws_region,
        )
        self._ecs_client = aws_session.client("ecs")

        resp = self._ecs_client.describe_clusters(clusters=[self._ecs_cluster])
        clusters = resp.get("clusters") or []
        if not clusters or clusters[0]["status"] != "ACTIVE":
            logger.info(f"ECS cluster '{self._ecs_cluster}' missing, creating it.")
            self._ecs_client.create_cluster(clusterName=self._ecs_cluster)

        try:
            resp = self._ecs_client.describe_task_definition(taskDefinition=self._ecs_task_definition)
        except self._ecs_client.exceptions.ClientException:
            logger.info(f"ECS task definition '{self._ecs_task_definition}' missing, creating it.")
            iam_client = aws_session.client("iam")
            try:
                resp = iam_client.get_role(RoleName="ecsTaskExecutionRole")
                execution_role_arn = resp["Role"]["Arn"]
            except iam_client.exceptions.NoSuchEntityException:
                resp = iam_client.create_role(
                    RoleName="ecsTaskExecutionRole",
                    AssumeRolePolicyDocument=(
                        '{"Version": "2012-10-17", '
                        '"Statement": [{"Effect": "Allow", '
                        '"Principal": {"Service": "ecs-tasks.amazonaws.com"}, "Action": "sts:AssumeRole"}]}'
                    ),
                )
                execution_role_arn = resp["Role"]["Arn"]
                iam_client.attach_role_policy(
                    RoleName="ecsTaskExecutionRole",
                    PolicyArn="arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy",
                )

            resp = self._ecs_client.register_task_definition(
                family=self._ecs_task_definition,
                cpu=str(self._ecs_task_cpu * 1024),
                memory=str(self._ecs_task_memory_gb * 1024),
                runtimePlatform={"cpuArchitecture": "X86_64", "operatingSystemFamily": "LINUX"},
                networkMode="awsvpc",
                containerDefinitions=[{"name": "scaler-container", "image": self._ecs_task_image, "essential": True}],
                requiresCompatibilities=["FARGATE"],
                executionRoleArn=execution_role_arn,
            )
        self._ecs_task_definition = resp["taskDefinition"]["taskDefinitionArn"]

    def _build_task_command(self, unit_id: str) -> str:
        link_arguments = child_link_arguments(
            self._children_address,
            self._cloud_children_config,
            unit_id,
            self._ecs_task_cpu,
            self._drain_timeout_seconds,
            self._unit_timeout_seconds,
        )
        command = (
            f"scaler_worker_manager native {self._advertised_scheduler_address!r} "
            f"{link_arguments} "
            f"--worker-id-prefix ECS "
            f"--per-worker-task-queue-size {self._per_worker_task_queue_size} "
            f"--heartbeat-interval-seconds {self._heartbeat_interval_seconds} "
            f"--garbage-collect-interval-seconds {self._garbage_collect_interval_seconds} "
            f"--death-timeout-seconds {self._death_timeout_seconds} "
            f"--trim-memory-threshold-bytes {self._trim_memory_threshold_bytes} "
            f"--event-loop {self._event_loop} "
            f"--io-threads {self._io_threads}"
        )

        if self._hard_processor_suspend:
            command += " --hard-processor-suspend"

        if not self._otel_relay:
            command += " --otel-relay false"

        if self._object_storage_address:
            command += f" --object-storage-address {self._object_storage_address!r}"

        capabilities = str(self._capabilities)
        if capabilities:
            command += f" --per-worker-capabilities={capabilities}"

        command += f" --worker-manager-id {self._worker_manager_id}"

        if self._preload is not None:
            command += f" --preload {shlex.quote(self._preload)}"

        return command

    async def create_unit(self, unit_id: str) -> UnitHandle:
        resp = await asyncio.to_thread(
            self._ecs_client.run_task,
            cluster=self._ecs_cluster,
            taskDefinition=self._ecs_task_definition,
            launchType="FARGATE",
            overrides={
                "containerOverrides": [
                    {
                        "name": "scaler-container",
                        "environment": [
                            {"name": "COMMAND", "value": self._build_task_command(unit_id)},
                            {"name": "PYTHON_REQUIREMENTS", "value": self._requirements_content},
                            {"name": "PYTHON_VERSION", "value": self._python_version},
                            *(
                                {"name": name, "value": value}
                                for name, value in unit_environment(self._worker_manager_config).items()
                            ),
                        ],
                    }
                ]
            },
            networkConfiguration={"awsvpcConfiguration": {"subnets": self._ecs_subnets, "assignPublicIp": "ENABLED"}},
        )

        failures = resp.get("failures") or []
        if failures:
            raise RuntimeError(f"ECS run task failed: {failures}")

        tasks = resp.get("tasks") or []
        if len(tasks) != 1:
            raise RuntimeError(f"ECS run task returned {len(tasks)} tasks, expected one")

        task_arn = tasks[0]["taskArn"]
        logger.info(f"started ECS task {task_arn!r}")
        return task_arn

    async def destroy_unit(self, handle: UnitHandle) -> None:
        resp = await asyncio.to_thread(
            self._ecs_client.stop_task,
            cluster=self._ecs_cluster,
            task=handle,
            reason="Shutdown requested by ECS worker manager",
        )
        failures = resp.get("failures") or []
        if failures:
            raise RuntimeError(f"ECS stop task {handle!r} failed: {failures}")
        logger.info(f"stopped ECS task {handle!r}")

    def check_unit_liveness(self, handle: UnitHandle) -> UnitLiveness:
        return UnitLiveness.alive  # a lost task says nothing: the unit timeout catches it

    def max_units(self) -> int:
        return self._max_instances

    def task_concurrency_per_unit(self) -> int:
        return self._ecs_task_cpu

    def startup_timeout_seconds(self) -> int:
        return self._startup_timeout_seconds

    def drain_deadline_margin_seconds(self) -> int:
        return CHILD_DRAIN_TIMEOUT_MARGIN_SECONDS


class ECSWorkerManager:
    def __init__(self, config: ECSWorkerManagerConfig) -> None:
        children_address = config.worker_manager_config.children_address
        assert children_address is not None
        self._runner = WorkerManagerRunner(
            name="worker_manager_ecs",
            worker_manager_config=config.worker_manager_config,
            heartbeat_interval_seconds=config.worker_config.heartbeat_interval_seconds,
            create_unit_controller=lambda children_address: ProvisionerUnitController(
                ECSWorkerProvisioner(config, children_address),
                config.worker_config.per_worker_capabilities,
                config.worker_manager_config,
            ),
            children_address=children_address,
            io_threads=config.worker_config.io_threads,
            otel_relay=config.worker_manager_config.otel_relay,
        )

    def run(self) -> None:
        self._runner.run()
