import logging

from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig
from scaler.worker_manager.cloud.aws_eks.deployments import read_deployments
from scaler.worker_manager.cloud.aws_eks.kubernetes_api import KubernetesAPI, find_missing_permissions
from scaler.worker_manager.cloud.aws_eks.unit_controller import EKSUnitController
from scaler.worker_manager.runner import WorkerManagerRunner

logger = logging.getLogger(__name__)


class EKSWorkerManager:
    """Runs units as the pods of the Deployments of an EKS cluster that carry its annotation.

    It refuses to start if the cluster denies it a permission it needs, or if no Deployment can run units.
    """

    def __init__(self, config: EKSWorkerManagerConfig) -> None:
        api = KubernetesAPI(config)
        missing = find_missing_permissions(api, config)
        if missing:
            raise ValueError(
                f"the cluster denies this worker manager these permissions in namespace {config.namespace!r}: "
                + ", ".join(str(permission) for permission in missing)
            )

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
            create_unit_controller=lambda _children_address: EKSUnitController(config, api, deployments, refused),
            children_address=children_address,
            io_threads=config.worker_config.io_threads,
            otel_relay=config.worker_manager_config.otel_relay,
        )

    def run(self) -> None:
        self._runner.run()
