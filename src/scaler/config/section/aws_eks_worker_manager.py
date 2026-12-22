import dataclasses
import enum
from typing import ClassVar, List, Optional, Tuple

from scaler.config import defaults
from scaler.config.common.logging import LoggingConfig
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.config_class import ConfigClass

# The worker options that the worker manager itself uses: the others belong to the start command of the pods.
MANAGER_WORKER_OPTIONS = ("heartbeat_interval_seconds", "io_threads", "event_loop")


class EKSUnitKind(enum.Enum):
    replica = enum.auto()  # a unit is a replica of the Deployment, whose count the worker manager sets
    job = enum.auto()  # a unit is a Job made from the Deployment's pod template


@dataclasses.dataclass
class EKSWorkerManagerConfig(ConfigClass):
    _tag: ClassVar[str] = "aws_eks"

    worker_manager_config: WorkerManagerConfig

    deployment_annotation: str = dataclasses.field(
        metadata=dict(
            required=True,
            help="KEY=VALUE: the Deployments of the namespace whose annotation KEY has this VALUE run the units",
        )
    )

    worker_config: WorkerConfig = dataclasses.field(default_factory=WorkerConfig)
    logging_config: LoggingConfig = dataclasses.field(default_factory=LoggingConfig)

    eks_cluster: Optional[str] = dataclasses.field(
        default=None,
        metadata=dict(
            help="name of the EKS cluster whose Deployments run the units. Defaults to the only cluster of aws_region"
        ),
    )
    aws_region: str = dataclasses.field(default="us-east-1", metadata=dict(help="AWS region of the EKS cluster"))
    namespace: str = dataclasses.field(default="default", metadata=dict(help="Kubernetes namespace of the Deployments"))
    unit_kind: EKSUnitKind = dataclasses.field(
        default=EKSUnitKind.replica,
        metadata=dict(
            help=(
                "replica: a unit is a replica of a Deployment, whose replica count the worker manager sets. "
                "job: a unit is a Job that the worker manager makes from a Deployment's pod template"
            )
        ),
    )
    capabilities_annotation: str = dataclasses.field(
        default="scaler/capabilities",
        metadata=dict(
            help=(
                "Deployment annotation with the capabilities of the workers of each unit, in the format of "
                "--per-worker-capabilities. A Deployment without it has none"
            )
        ),
    )
    workers_per_unit_annotation: str = dataclasses.field(
        default="scaler/workers-per-unit",
        metadata=dict(help="Deployment annotation with the number of workers that each unit runs. Required"),
    )
    max_units_annotation: str = dataclasses.field(
        default="scaler/max-units",
        metadata=dict(
            help=(
                "Deployment annotation with the most units of it that run at once, at least 0. "
                "A Deployment without it has no cap but max_task_concurrency"
            )
        ),
    )
    scale_down_hysteresis_annotation: str = dataclasses.field(
        default="scaler/scale-down-hysteresis-units",
        metadata=dict(
            help=(
                "Deployment annotation with the fraction of a unit that the units left after a scale-down must "
                "have to spare, from 0 (the default) to below 1"
            )
        ),
    )

    aws_access_key_id: Optional[str] = dataclasses.field(
        default=None, metadata=dict(help="AWS access key id. Without a key or a command, boto3 finds the credentials")
    )
    aws_secret_access_key: Optional[str] = dataclasses.field(
        default=None, metadata=dict(help="AWS secret access key, with aws_access_key_id")
    )
    aws_session_token: Optional[str] = dataclasses.field(
        default=None, metadata=dict(help="AWS session token of temporary credentials, with aws_access_key_id")
    )
    aws_credentials_command: Optional[str] = dataclasses.field(
        default=None,
        metadata=dict(
            help=(
                "command that prints AWS credentials as JSON in the credential_process format of the AWS CLI. "
                "It runs again before the credentials expire and when the cluster answers 401 or 403"
            )
        ),
    )

    https_proxy: Optional[str] = dataclasses.field(
        default=None,
        metadata=dict(
            help=(
                "proxy for AWS and for the cluster's API server, such as http://proxy:3128. "
                "Defaults to the HTTPS_PROXY environment variable"
            )
        ),
    )
    no_proxy: Optional[str] = dataclasses.field(
        default=None,
        metadata=dict(
            help="comma-separated hosts that bypass https_proxy. Defaults to the NO_PROXY environment variable"
        ),
    )

    def __post_init__(self) -> None:
        if self.worker_manager_config.children_address is None:
            raise ValueError("children_address must be an address that the pods can reach.")
        if self.eks_cluster == "":
            raise ValueError("eks_cluster cannot be empty: leave it out to use the only cluster of aws_region.")
        self.deployment_annotation_key_and_value()

        has_key = self.aws_access_key_id is not None or self.aws_secret_access_key is not None
        if has_key and (self.aws_access_key_id is None or self.aws_secret_access_key is None):
            raise ValueError("aws_access_key_id and aws_secret_access_key go together.")
        if self.aws_session_token is not None and not has_key:
            raise ValueError("aws_session_token needs aws_access_key_id and aws_secret_access_key.")
        if has_key and self.aws_credentials_command is not None:
            raise ValueError("give either the AWS key or aws_credentials_command, not both.")

        chart_options = self._options_of_the_pods()
        if chart_options:
            raise ValueError(
                f"{', '.join(chart_options)}: the start command of the pods takes these, not this worker manager."
            )

    def deployment_annotation_key_and_value(self) -> Tuple[str, str]:
        key, separator, value = self.deployment_annotation.partition("=")
        if not separator or not key:
            raise ValueError(f"deployment_annotation must be KEY=VALUE, got {self.deployment_annotation!r}.")
        return key, value

    def _options_of_the_pods(self) -> List[str]:
        """The options given that only the units would use: the chart's start command holds the units' options."""
        options = []
        default_worker_config = WorkerConfig()
        for field in dataclasses.fields(WorkerConfig):
            if field.name in MANAGER_WORKER_OPTIONS:
                continue
            if getattr(self.worker_config, field.name) != getattr(default_worker_config, field.name):
                options.append(field.name)

        worker_manager_config = self.worker_manager_config
        if worker_manager_config.advertised_scheduler_address is not None:
            options.append("advertised_scheduler_address")
        if worker_manager_config.object_storage_address is not None:
            options.append("object_storage_address")
        if worker_manager_config.drain_timeout_seconds != defaults.DEFAULT_WORKER_MANAGER_DRAIN_TIMEOUT_SECONDS:
            options.append("drain_timeout_seconds")
        if worker_manager_config.otel_advertised_endpoint is not None:
            options.append("otel_advertised_endpoint")
        return options
