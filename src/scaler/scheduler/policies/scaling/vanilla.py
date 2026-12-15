import logging
from typing import Dict, List, Mapping, Tuple

from scaler.config.constants import (
    NO_LIMIT,
    SCALING_POLICY_INCREMENTAL_LOWER_RATIO,
    SCALING_POLICY_INCREMENTAL_UPPER_RATIO,
)
from scaler.protocol.capnp import WorkerManagerCommand
from scaler.scheduler.policies.scaling.estimators.incremental_ratio import IncrementalRatioEstimator
from scaler.scheduler.policies.scaling.mixins import ScalingPolicy
from scaler.scheduler.policies.scaling.types import WorkerManagerBounds
from scaler.scheduler.policies.scaling.utility import build_set_desired_command, forget_departed_managers
from scaler.scheduler.types import ClusterState, WorkerManagerInfo
from scaler.utility.identifiers import WorkerManagerID

logger = logging.getLogger(__name__)


class VanillaScalingPolicy(ScalingPolicy):
    """
    Scaling policy that scales workers based on task-to-worker ratio.

    Decisions depend only on the current observation. The last count logged per manager is kept for logging.
    Each manager's count is kept within its bounds; a manager without bounds ranges from 0 to its advertised maximum.
    """

    def __init__(self, bounds: Dict[WorkerManagerID, WorkerManagerBounds]) -> None:
        self._bounds = bounds
        self._estimator = IncrementalRatioEstimator(
            lower_task_ratio=SCALING_POLICY_INCREMENTAL_LOWER_RATIO,
            upper_task_ratio=SCALING_POLICY_INCREMENTAL_UPPER_RATIO,
        )
        self._logged_desired_by_manager: Dict[WorkerManagerID, int] = {}

    def get_scaling_commands(
        self, worker_manager_id: WorkerManagerID, cluster_state: ClusterState
    ) -> List[WorkerManagerCommand]:
        forget_departed_managers(self._logged_desired_by_manager, set(cluster_state.managers))

        desired = self._compute_desired_worker_count(worker_manager_id, cluster_state)
        desired_per_capset: List[Tuple[Mapping[str, int], int]] = [({}, desired)]
        return [build_set_desired_command(desired_per_capset)]

    def _compute_desired_worker_count(self, manager_id: WorkerManagerID, cluster_state: ClusterState) -> int:
        """Compute the target worker count for this manager from the cluster state."""
        info = cluster_state.managers[manager_id]
        current = info.worker_count
        task_count = cluster_state.n_tasks
        serving_workers = cluster_state.n_workers - cluster_state.n_draining_workers

        self._estimator.update(cluster_state)
        floor_held = floor_held_worker_count(manager_id, self._bounds, cluster_state.managers)
        desired = target_from_demand(current, serving_workers, self._estimator.estimate(), floor_held)
        bounds = self._bounds.get(manager_id, WorkerManagerBounds(max_task_concurrency=None))
        desired = clamp_to_bounds(desired, bounds, info.max_task_concurrency)
        self.__log_decision(manager_id, task_count, serving_workers, current, desired)
        return desired

    def __log_decision(
        self, manager_id: WorkerManagerID, task_count: int, worker_count: int, current: int, desired: int
    ) -> None:
        """Logs a request to change a manager's worker count, once per run of that same request.

        The request repeats every heartbeat until the manager reaches the count, and forever if it cannot.
        """

        if desired == current:
            self._logged_desired_by_manager.pop(manager_id, None)
            return

        if self._logged_desired_by_manager.get(manager_id) == desired:
            return

        self._logged_desired_by_manager[manager_id] = desired
        logger.info(
            f"scaling {manager_id!r}: tasks={task_count}, workers={worker_count}, current={current} -> "
            f"desired={desired}"
        )


def target_from_demand(current: int, serving_workers: int, demand: int, floor_held: int) -> int:
    """The count the cluster-wide worker `demand` asks of a manager that holds `current` workers, before its bounds.

    Shrinking aims at the demand, less the `floor_held` other managers keep."""
    if demand > serving_workers:
        return current + 1
    if demand < serving_workers:
        return max(0, demand - floor_held)
    return current


def clamp_to_bounds(desired: int, bounds: WorkerManagerBounds, advertised_max_task_concurrency: int) -> int:
    """Keep `desired` within `bounds`, whose cap never exceeds the manager's advertised maximum (NO_LIMIT: none)."""
    caps = [
        cap for cap in (bounds.max_task_concurrency, advertised_max_task_concurrency) if cap not in (None, NO_LIMIT)
    ]
    if not caps:
        return max(bounds.min_task_concurrency, desired)

    cap = min(caps)
    return max(min(bounds.min_task_concurrency, cap), min(desired, cap))


def floor_held_worker_count(
    manager_id: WorkerManagerID,
    bounds_by_manager: Mapping[WorkerManagerID, WorkerManagerBounds],
    worker_manager_infos: Mapping[WorkerManagerID, WorkerManagerInfo],
) -> int:
    """The connected workers that managers other than `manager_id` hold at their floors.

    A manager never drops below its floor, so these workers are safe to count as supply. Workers above a floor
    are not: two scaling managers sized from one snapshot would each subtract the other and drain together."""
    return sum(
        min(info.worker_count, bounds_by_manager[other_id].min_task_concurrency)
        for other_id, info in worker_manager_infos.items()
        if other_id != manager_id and other_id in bounds_by_manager
    )
