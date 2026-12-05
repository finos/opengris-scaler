import logging

from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig
from scaler.worker_manager.cloud.aws_eks.deployments import read_deployments
from scaler.worker_manager.cloud.aws_eks.fleet_controller import EKSFleetController
from scaler.worker_manager.cloud.aws_eks.kubernetes_api import KubernetesAPI
from scaler.worker_manager.runner import WorkerManagerRunner

logger = logging.getLogger(__name__)


class EKSWorkerManager:
    """Runs units as the pods of the Deployments of an EKS cluster that carry its annotation.

    It reads the Deployments at start, and refuses to start if it cannot, or if none has the annotation.
    """

    def __init__(self, config: EKSWorkerManagerConfig) -> None:
        api = KubernetesAPI(config)
        deployments, refused = read_deployments(api, config)
        if not deployments:
            reasons = "".join(f"\n  {name}: {reason}" for name, reason in refused.items())
            raise ValueError(
                f"no Deployment of namespace {config.namespace!r} with the annotation {config.deployment_annotation} "
                f"can run units{reasons}"
            )

        children_address = config.worker_manager_config.children_address
        assert children_address is not None
        self._runner = WorkerManagerRunner(
            name="worker_manager_eks",
            worker_manager_config=config.worker_manager_config,
            heartbeat_interval_seconds=config.worker_config.heartbeat_interval_seconds,
            create_fleet_controller=lambda _children_address: EKSFleetController(config, api, deployments, refused),
            children_address=children_address,
            io_threads=config.worker_config.io_threads,
        )

    def run(self) -> None:
        self._runner.run()
