import dataclasses
from typing import ClassVar, List, Optional

from scaler.config.common.cloud_children import CloudChildrenConfig
from scaler.config.common.logging import LoggingConfig
from scaler.config.common.python_worker_environment import PythonWorkerEnvironmentConfig
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.config_class import ConfigClass
from scaler.config.type_utils import parse_comma_separated_list


@dataclasses.dataclass
class ECSWorkerManagerConfig(ConfigClass):
    _tag: ClassVar[str] = "aws_ecs"

    worker_manager_config: WorkerManagerConfig
    cloud_children_config: CloudChildrenConfig = dataclasses.field(default_factory=CloudChildrenConfig)

    worker_config: WorkerConfig = dataclasses.field(default_factory=WorkerConfig)
    logging_config: LoggingConfig = dataclasses.field(default_factory=LoggingConfig)

    # AWS / ECS specific configuration
    aws_access_key_id: Optional[str] = dataclasses.field(
        default=None, metadata=dict(env_var="AWS_ACCESS_KEY_ID", help="AWS access key id")
    )
    aws_secret_access_key: Optional[str] = dataclasses.field(
        default=None, metadata=dict(env_var="AWS_SECRET_ACCESS_KEY", help="AWS secret access key")
    )
    aws_region: str = dataclasses.field(default="us-east-1", metadata=dict(help="AWS region for ECS cluster"))
    ecs_subnets: List[str] = dataclasses.field(
        default_factory=list,
        metadata=dict(
            type=parse_comma_separated_list, required=True, help="Comma-separated list of AWS subnet IDs for ECS tasks"
        ),
    )
    ecs_cluster: str = dataclasses.field(default="scaler-cluster", metadata=dict(help="ECS cluster name"))
    ecs_task_image: str = dataclasses.field(
        default="public.ecr.aws/v4u8j8r6/scaler:latest", metadata=dict(help="Container image used for ECS tasks")
    )
    python_worker_environment: PythonWorkerEnvironmentConfig = dataclasses.field(
        default_factory=PythonWorkerEnvironmentConfig
    )
    ecs_task_definition: str = dataclasses.field(
        default="scaler-task-definition", metadata=dict(help="ECS task definition")
    )
    ecs_task_cpu: int = dataclasses.field(
        default=4, metadata=dict(help="Number of vCPUs for task (used to derive worker count)")
    )
    ecs_task_memory_gb: int = dataclasses.field(default=30, metadata=dict(help="Task memory in GB for Fargate"))

    def __post_init__(self) -> None:
        if self.ecs_task_cpu <= 0:
            raise ValueError("ecs_task_cpu must be a positive integer.")
        if self.ecs_task_memory_gb <= 0:
            raise ValueError("ecs_task_memory_gb must be a positive integer.")
        if not isinstance(self.ecs_subnets, list) or len(self.ecs_subnets) == 0:
            raise ValueError("ecs_subnets must be a non-empty list of subnet ids.")
        if not self.ecs_cluster:
            raise ValueError("ecs_cluster cannot be an empty string.")
        if not self.ecs_task_definition:
            raise ValueError("ecs_task_definition cannot be an empty string.")
        if not self.ecs_task_image:
            raise ValueError("ecs_task_image cannot be an empty string.")
        if not self.python_worker_environment.requirements_txt:
            raise ValueError("--requirements-txt must be provided")
        if not self.python_worker_environment.python_version:
            raise ValueError("--python-version must be provided")
        if self.worker_manager_config.children_address is None:
            raise ValueError("children_address must be an address the provisioned resources can reach.")
