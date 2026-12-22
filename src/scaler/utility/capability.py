import collections.abc
import re
from typing import AbstractSet, TypeAlias

Capabilities: TypeAlias = AbstractSet[str]
FrozenCapabilities: TypeAlias = frozenset[str]


def validate_capabilities(capabilities: Capabilities) -> None:
    if not isinstance(capabilities, collections.abc.Set):
        raise TypeError("Capabilities must be a set of names")

    for name in capabilities:
        if not isinstance(name, str):
            raise TypeError("Capability names must be strings")
        if not re.fullmatch(r"[A-Za-z0-9._-]+", name):
            raise ValueError(
                f"Invalid capability name {name!r}. Use one or more letters, digits, dots, underscores or hyphens only."
            )


def capabilities_to_list(capabilities: Capabilities) -> list[str]:
    return sorted(capabilities)
