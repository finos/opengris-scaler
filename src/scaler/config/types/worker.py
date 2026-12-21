import dataclasses
import re
from typing import AbstractSet, List, Self

from scaler.config.mixins import ConfigType


@dataclasses.dataclass
class WorkerNames(ConfigType):
    """Parses a comma-separated string of worker names into a list."""

    names: List[str] = dataclasses.field(default_factory=list)

    @classmethod
    def from_string(cls, value: str) -> Self:
        if not value:
            return cls([])
        names = [name.strip() for name in value.split(",")]
        return cls(names)

    def __str__(self) -> str:
        if self.names:
            return ",".join(self.names)
        return "<empty>"

    def __len__(self) -> int:
        return len(self.names)


@dataclasses.dataclass(frozen=True)
class WorkerCapabilities(ConfigType):
    """An immutable snapshot of a worker's capability names."""

    capabilities: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if not isinstance(self.capabilities, frozenset):
            raise TypeError("Capabilities must be a frozenset of names")
        self._validate_names(self.capabilities)

    @classmethod
    def from_set(cls, capabilities: set[str]) -> Self:
        cls._require_set(capabilities)
        return cls(frozenset(capabilities))

    @classmethod
    def validate_capabilities(cls, capabilities: set[str]) -> None:
        cls._require_set(capabilities)
        cls._validate_names(capabilities)

    @staticmethod
    def _require_set(capabilities: set[str]) -> None:
        if not isinstance(capabilities, set):
            raise TypeError("Capabilities must be a set of names")

    @staticmethod
    def _validate_names(capabilities: AbstractSet[str]) -> None:
        for name in capabilities:
            if not isinstance(name, str):
                raise TypeError("Capability names must be strings")
            if not re.fullmatch(r"[A-Za-z0-9._-]+", name):
                raise ValueError(
                    f"Invalid capability name {name!r}. "
                    "Use one or more letters, digits, dots, underscores or hyphens only."
                )

    @classmethod
    def from_string(cls, value: str) -> Self:
        return cls.from_set({name.strip() for name in value.split(",")}) if value else cls()

    def __str__(self) -> str:
        return ",".join(sorted(self.capabilities))
