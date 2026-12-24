from typing import assert_never

from scaler.config.common.policy import (
    AllocationUnion,
    CapabilityAllocationConfig,
    CapabilityScalingConfig,
    EvenLoadAllocationConfig,
    ScalingUnion,
    StaticScalingConfig,
    VanillaScalingConfig,
    WaterfallScalingConfig,
)
from scaler.scheduler.policies.allocation.capability import CapabilityAllocationPolicy
from scaler.scheduler.policies.allocation.even_load import EvenLoadAllocationPolicy
from scaler.scheduler.policies.allocation.mixins import TaskAllocationPolicy
from scaler.scheduler.policies.scaling.capability import CapabilityScalingPolicy
from scaler.scheduler.policies.scaling.mixins import ScalingPolicy
from scaler.scheduler.policies.scaling.static import StaticScalingPolicy
from scaler.scheduler.policies.scaling.types import WorkerManagerBounds
from scaler.scheduler.policies.scaling.vanilla import VanillaScalingPolicy
from scaler.scheduler.policies.scaling.waterfall import WaterfallScalingPolicy
from scaler.utility.identifiers import WorkerManagerID


def create_allocation_policy(config: AllocationUnion) -> TaskAllocationPolicy:
    match config:
        case EvenLoadAllocationConfig():
            return EvenLoadAllocationPolicy()
        case CapabilityAllocationConfig():
            return CapabilityAllocationPolicy()
        case _:
            assert_never(config)


def create_scaling_policy(config: ScalingUnion) -> ScalingPolicy:
    match config:
        case StaticScalingConfig():
            targets = {
                WorkerManagerID.from_string(manager_id): manager.task_concurrency
                for manager_id, manager in (config.managers or {}).items()
            }
            return StaticScalingPolicy(config.task_concurrency, targets)
        case VanillaScalingConfig():
            bounds = {
                WorkerManagerID.from_string(manager_id): WorkerManagerBounds(
                    min_task_concurrency=manager.min_task_concurrency, max_task_concurrency=manager.max_task_concurrency
                )
                for manager_id, manager in (config.managers or {}).items()
            }
            return VanillaScalingPolicy(bounds)
        case CapabilityScalingConfig():
            return CapabilityScalingPolicy()
        case WaterfallScalingConfig():
            rules = {
                WorkerManagerID.from_string(manager_id): manager for manager_id, manager in config.managers.items()
            }
            return WaterfallScalingPolicy(rules)
        case _:
            assert_never(config)
