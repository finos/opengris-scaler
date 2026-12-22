import dataclasses
from typing import ClassVar, Optional

from scaler.config.common.logging import LoggingConfig
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.config_class import ConfigClass
from scaler.config.constants import AWS_BATCH_MIN_JOB_TIMEOUT_SECONDS

DEFAULT_AWS_MAX_CONCURRENT_JOBS = 100
DEFAULT_AWS_JOB_TIMEOUT_SECONDS = 3600
DEFAULT_AWS_REGION = "us-east-1"
DEFAULT_S3_PREFIX = "scaler-tasks"


@dataclasses.dataclass
class AWSBatchWorkerManagerConfig(ConfigClass):
    _tag: ClassVar[str] = "aws_batch"

    worker_manager_config: WorkerManagerConfig

    job_queue: str = dataclasses.field(metadata=dict(short="-q", help="AWS Batch job queue name"))
    job_definition: str = dataclasses.field(metadata=dict(short="-d", help="AWS Batch job definition name"))
    s3_bucket: str = dataclasses.field(metadata=dict(help="S3 bucket for task data"))

    worker_config: WorkerConfig = dataclasses.field(default_factory=WorkerConfig)
    logging_config: LoggingConfig = dataclasses.field(default_factory=LoggingConfig)

    name: Optional[str] = dataclasses.field(
        default=None, metadata=dict(short="-n", help="worker name (default: AWS|<random hex>)")
    )
    aws_region: str = dataclasses.field(default=DEFAULT_AWS_REGION, metadata=dict(help="AWS region"))
    s3_prefix: str = dataclasses.field(default=DEFAULT_S3_PREFIX, metadata=dict(help="S3 prefix for task data"))
    max_concurrent_jobs: int = dataclasses.field(
        default=DEFAULT_AWS_MAX_CONCURRENT_JOBS, metadata=dict(short="-mcj", help="maximum concurrent jobs")
    )
    job_timeout_seconds: int = dataclasses.field(
        default=DEFAULT_AWS_JOB_TIMEOUT_SECONDS,
        metadata=dict(help=f"job timeout in seconds, at least {AWS_BATCH_MIN_JOB_TIMEOUT_SECONDS}"),
    )

    def __post_init__(self) -> None:
        if not self.job_queue:
            raise ValueError("job_queue cannot be an empty string.")
        if not self.job_definition:
            raise ValueError("job_definition cannot be an empty string.")
        if not self.s3_bucket:
            raise ValueError("s3_bucket cannot be an empty string.")
        if self.max_concurrent_jobs <= 0:
            raise ValueError("max_concurrent_jobs must be a positive integer.")
        if self.job_timeout_seconds < AWS_BATCH_MIN_JOB_TIMEOUT_SECONDS:
            raise ValueError(f"job_timeout_seconds must be at least {AWS_BATCH_MIN_JOB_TIMEOUT_SECONDS}.")
