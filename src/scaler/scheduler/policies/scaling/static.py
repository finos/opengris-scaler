import logging
from typing import Dict, List, Optional

from scaler.config.constants import NO_LIMIT
from scaler.protocol.capnp import WorkerManagerCommand
from scaler.scheduler.policies.scaling.mixins import ScalingPolicy
from scaler.scheduler.policies.scaling.utility import build_set_desired_command
from scaler.scheduler.types import ClusterState
from scaler.utility.identifiers import WorkerManagerID

logger = logging.getLogger(__name__)


class StaticScalingPolicy(ScalingPolicy):
    """Requests a fixed task concurrency from each worker manager, whatever the load.

    A manager named in `task_concurrency_by_manager` gets its own count, any other gets `task_concurrency`.
    With no count, a manager is asked for the maximum task concurrency it advertises, which also caps every count.
    A manager that advertises no limit has no maximum to ask for, so it needs a count.
    """

    def __init__(
        self, task_concurrency: Optional[int], task_concurrency_by_manager: Dict[WorkerManagerID, int]
    ) -> None:
        self._task_concurrency = task_concurrency
        self._task_concurrency_by_manager = task_concurrency_by_manager

    def get_scaling_commands(
        self, worker_manager_id: WorkerManagerID, cluster_state: ClusterState
    ) -> List[WorkerManagerCommand]:
        info = cluster_state.managers[worker_manager_id]
        task_concurrency = self._task_concurrency_by_manager.get(worker_manager_id, self._task_concurrency)
        if task_concurrency is None and info.max_task_concurrency == NO_LIMIT:
            logger.error(f"{worker_manager_id!r} has no task concurrency limit: static scaling needs a count for it")
            return []
        desired = info.max_task_concurrency
        if task_concurrency is not None:
            desired = task_concurrency if desired == NO_LIMIT else min(task_concurrency, desired)
        return [build_set_desired_command([(frozenset(), desired)])]
