import dataclasses
from typing import ClassVar, Dict, Optional, Union

from scaler.config.config_class import ConfigClass


@dataclasses.dataclass
class EvenLoadAllocationConfig(ConfigClass):
    _tag: ClassVar[str] = "even_load"


@dataclasses.dataclass
class CapabilityAllocationConfig(ConfigClass):
    _tag: ClassVar[str] = "capability"


AllocationUnion = Union[EvenLoadAllocationConfig, CapabilityAllocationConfig]


@dataclasses.dataclass
class StaticManagerConfig(ConfigClass):
    task_concurrency: int

    def __post_init__(self) -> None:
        _validate_count("task_concurrency", self.task_concurrency)


@dataclasses.dataclass
class StaticScalingConfig(ConfigClass):
    _tag: ClassVar[str] = "static"

    task_concurrency: Optional[int] = None
    managers: Optional[Dict[str, StaticManagerConfig]] = None

    def __post_init__(self) -> None:
        if self.task_concurrency is not None and self.managers is not None:
            raise ValueError("static scaling accepts task_concurrency or managers, not both")
        if self.task_concurrency is not None:
            _validate_count("task_concurrency", self.task_concurrency)
        if self.managers is not None:
            _validate_managers(self.managers, StaticManagerConfig)


@dataclasses.dataclass
class VanillaManagerConfig(ConfigClass):
    min_task_concurrency: int = 0
    max_task_concurrency: Optional[int] = None

    def __post_init__(self) -> None:
        _validate_bounds(self.min_task_concurrency, self.max_task_concurrency)


@dataclasses.dataclass
class VanillaScalingConfig(ConfigClass):
    _tag: ClassVar[str] = "vanilla"

    managers: Optional[Dict[str, VanillaManagerConfig]] = None

    def __post_init__(self) -> None:
        if self.managers is not None:
            _validate_managers(self.managers, VanillaManagerConfig)


@dataclasses.dataclass(frozen=True)
class WaterfallManagerConfig(ConfigClass):
    priority: int
    min_task_concurrency: int = 0
    max_task_concurrency: Optional[int] = None

    def __post_init__(self) -> None:
        if type(self.priority) is not int:
            raise ValueError("priority must be an integer")
        _validate_bounds(self.min_task_concurrency, self.max_task_concurrency)


@dataclasses.dataclass
class WaterfallScalingConfig(ConfigClass):
    _tag: ClassVar[str] = "waterfall"

    managers: Dict[str, WaterfallManagerConfig]

    def __post_init__(self) -> None:
        if not self.managers:
            raise ValueError("waterfall scaling requires at least one worker manager")
        _validate_managers(self.managers, WaterfallManagerConfig)


@dataclasses.dataclass
class CapabilityScalingConfig(ConfigClass):
    _tag: ClassVar[str] = "capability"


ScalingUnion = Union[StaticScalingConfig, VanillaScalingConfig, WaterfallScalingConfig, CapabilityScalingConfig]


def _validate_count(name: str, count: int) -> None:
    if type(count) is not int or count < 0:
        raise ValueError(f"{name} must be a non-negative integer")


def _validate_bounds(minimum: int, maximum: Optional[int]) -> None:
    _validate_count("min_task_concurrency", minimum)
    if maximum is None:
        return
    _validate_count("max_task_concurrency", maximum)
    if minimum > maximum:
        raise ValueError("min_task_concurrency cannot exceed max_task_concurrency")


def _validate_managers(managers: object, manager_type: type[ConfigClass]) -> None:
    if not isinstance(managers, dict):
        raise ValueError("managers must be a dictionary")
    for manager_id, manager in managers.items():
        if not isinstance(manager_id, str) or not manager_id.strip():
            raise ValueError("worker manager ID must be a non-empty string")
        if not isinstance(manager, manager_type):
            raise ValueError(f"worker manager {manager_id!r} requires {manager_type.__name__}")
