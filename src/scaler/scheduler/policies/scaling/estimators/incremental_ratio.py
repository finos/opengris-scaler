from math import ceil
from typing import Optional

from scaler.scheduler.policies.scaling.estimators.mixins import ScalingEstimator
from scaler.scheduler.types import Capset, ClusterState


class IncrementalRatioEstimator(ScalingEstimator):
    """Ratio-based estimator that adjusts worker count incrementally.

    Scales up by one when the task/worker ratio exceeds the upper threshold, scales down to a floor when below the
    lower threshold, and holds steady in between.

    Estimates the generic tasks only, and raises NotImplementedError for a non-empty capability set query.
    """

    def __init__(self, lower_task_ratio: int, upper_task_ratio: int) -> None:
        self._lower_task_ratio = lower_task_ratio
        self._upper_task_ratio = upper_task_ratio
        self._cluster_state: Optional[ClusterState] = None

    def update(self, cluster_state: ClusterState) -> None:
        self._cluster_state = cluster_state

    def estimate(self, capabilities: Capset = frozenset()) -> int:
        if self._cluster_state is None:
            return 0

        if capabilities:
            raise NotImplementedError("IncrementalRatioEstimator does not estimate per capability set")

        state = self._cluster_state
        task_count = state.n_tasks_by_capset.get(capabilities, 0) if state.n_tasks_by_capset else state.n_tasks

        # Draining workers take no new task, so the ratio runs on the serving workers only.
        serving_workers = state.n_workers - state.n_draining_workers
        if serving_workers == 0:
            return 1 if task_count > 0 else 0

        task_ratio = task_count / serving_workers
        if task_ratio > self._upper_task_ratio:
            return serving_workers + 1
        if task_ratio < self._lower_task_ratio:
            return 0 if task_count == 0 else max(1, ceil(task_count / self._upper_task_ratio))
        return serving_workers
