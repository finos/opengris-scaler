import dataclasses
import logging
from math import ceil
from typing import Dict, List, Mapping, Tuple

from scaler.config.common.policy import WaterfallManagerConfig
from scaler.config.constants import NO_LIMIT
from scaler.config.defaults import TASKS_PER_WORKER
from scaler.protocol.capnp import WorkerManagerCommand
from scaler.scheduler.policies.scaling.mixins import ScalingPolicy
from scaler.scheduler.policies.scaling.utility import build_set_desired_command
from scaler.scheduler.types import ClusterState, WorkerManagerInfo
from scaler.utility.capability import FrozenCapabilities
from scaler.utility.identifiers import WorkerManagerID

logger = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class _Tier:
    """An online worker manager with limits resolved against its advertised capacity."""

    worker_manager_id: WorkerManagerID
    priority: int
    max_task_concurrency: int
    min_task_concurrency: int
    worker_count: int


class WaterfallScalingPolicy(ScalingPolicy):
    """Stateless declarative scaling policy that cascades worker allocation across prioritized worker managers.

    For each capability set, including the empty set, the policy computes a target worker count from task volume.
    It assigns workers to online managers in priority order, breaking ties by configuration order.

    Capability-aware allocation: only managers whose advertised capabilities are a superset of a task capset
    participate in that capset's allocation chain.
    """

    def __init__(self, rules: Mapping[WorkerManagerID, WaterfallManagerConfig]) -> None:
        self._rules = dict(sorted(rules.items(), key=lambda item: item[1].priority))

    def get_scaling_commands(
        self, worker_manager_id: WorkerManagerID, cluster_state: ClusterState
    ) -> List[WorkerManagerCommand]:
        if worker_manager_id not in self._rules:
            logger.warning(f"{worker_manager_id!r} not found in waterfall rules, skipping scaling")
            return []

        desired_per_capset = self._compute_desired_per_capset(worker_manager_id, cluster_state)
        return [build_set_desired_command(desired_per_capset)]

    def _compute_desired_per_capset(
        self, worker_manager_id: WorkerManagerID, cluster_state: ClusterState
    ) -> List[Tuple[FrozenCapabilities, int]]:
        """Compute desired worker count per capability set for this manager only.

        The generic target counts all tasks, not just those with an empty capability set.
        Only the generic request carries the manager's floor.
        After accounting for all floors, remaining demand fills higher-priority managers first.

        For each nonempty capset, matching online managers take demand up to their effective capacity.
        Overflow spills to the next matching online manager.
        The policy emits a capability-specific request only for a positive share.
        """
        generic_desired = self._allocate_generic_desired(worker_manager_id, cluster_state)
        result: List[Tuple[FrozenCapabilities, int]] = [(frozenset(), generic_desired)]
        for capset in cluster_state.n_tasks_by_capset:
            if not capset:
                continue
            cap_desired = self._allocate_capset_desired(worker_manager_id, capset, cluster_state)
            if cap_desired > 0:
                result.append((capset, cap_desired))

        return result

    def _allocate_generic_desired(self, worker_manager_id: WorkerManagerID, cluster_state: ClusterState) -> int:
        """Allocate this manager's share of the cluster-wide generic worker target."""
        tiers = self._online_tiers(cluster_state)
        current_tier = next(tier for tier in tiers if tier.worker_manager_id == worker_manager_id)
        target = target_worker_count(cluster_state.n_tasks)
        if target == 0 and lower_priority_tier_above_floor(current_tier, tiers):
            return max(current_tier.min_task_concurrency, current_tier.worker_count)
        return allocate(target, tiers)[worker_manager_id]

    def _online_tiers(self, cluster_state: ClusterState) -> List[_Tier]:
        """Resolve the concurrency limits of online managers in priority order."""
        tiers = []
        for manager_id, rule in self._rules.items():
            info = cluster_state.managers.get(manager_id)
            if info is None:
                continue
            capacity = self._effective_capacity(rule, info)
            floor = rule.min_task_concurrency
            if capacity != NO_LIMIT:
                floor = min(floor, capacity)
            tiers.append(_Tier(manager_id, rule.priority, capacity, floor, info.worker_count))
        return tiers

    def _allocate_capset_desired(
        self, worker_manager_id: WorkerManagerID, capset: FrozenCapabilities, cluster_state: ClusterState
    ) -> int:
        """Allocate this manager's share of the target for one capability set."""
        task_count = cluster_state.n_tasks_by_capset.get(capset, 0)
        remaining = target_worker_count(task_count)
        for manager_id, rule in self._rules.items():
            info = cluster_state.managers.get(manager_id)
            if info is None:
                continue
            if not capset <= info.capabilities:
                continue

            cap = self._effective_capacity(rule, info)
            if manager_id == worker_manager_id:
                return remaining if cap == NO_LIMIT else min(remaining, cap)
            remaining = 0 if cap == NO_LIMIT else max(0, remaining - cap)
        return 0

    @staticmethod
    def _effective_capacity(rule: WaterfallManagerConfig, info: WorkerManagerInfo) -> int:
        """The tier's worker capacity: the minimum finite limit, or NO_LIMIT when neither limit is finite."""
        if rule.max_task_concurrency is None:
            return info.max_task_concurrency
        if info.max_task_concurrency == NO_LIMIT:
            return rule.max_task_concurrency
        return min(rule.max_task_concurrency, info.max_task_concurrency)


def target_worker_count(task_count: int) -> int:
    """The workers the cluster needs for `task_count` tasks, rounded up."""
    return ceil(task_count / TASKS_PER_WORKER)


def allocate(target: int, tiers: List[_Tier]) -> Dict[WorkerManagerID, int]:
    """Split `target` workers over `tiers`, given in priority order.

    Every floor counts as supply first; the rest fills each tier above its floor, up to its cap, in order.
    A tier without a cap absorbs all remaining demand."""
    remaining = max(0, target - sum(tier.min_task_concurrency for tier in tiers))
    allocation = {}
    for tier in tiers:
        share = (
            remaining
            if tier.max_task_concurrency == NO_LIMIT
            else min(remaining, tier.max_task_concurrency - tier.min_task_concurrency)
        )
        allocation[tier.worker_manager_id] = tier.min_task_concurrency + share
        remaining -= share
    return allocation


def lower_priority_tier_above_floor(tier: _Tier, tiers: List[_Tier]) -> bool:
    """With no tasks, `tier` keeps its workers while a lower-priority tier still drains toward its floor."""
    return any(other.priority > tier.priority and other.worker_count > other.min_task_concurrency for other in tiers)
