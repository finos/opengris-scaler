from typing import Union

from scaler.config.section.aws_batch_worker_manager import AWSBatchWorkerManagerConfig
from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig
from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig
from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig
from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig
from scaler.config.section.symphony_worker_manager import SymphonyWorkerManagerConfig

WorkerManagerUnion = Union[
    NativeWorkerManagerConfig,
    SymphonyWorkerManagerConfig,
    ECSWorkerManagerConfig,
    AWSBatchWorkerManagerConfig,
    ORBAWSEC2WorkerManagerConfig,
    OCIInstanceWorkerManagerConfig,
    OCIJobWorkerManagerConfig,
    EKSWorkerManagerConfig,
]
