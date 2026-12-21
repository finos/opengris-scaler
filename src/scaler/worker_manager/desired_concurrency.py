from __future__ import annotations

from typing import TYPE_CHECKING, AbstractSet, List

if TYPE_CHECKING:
    from scaler.protocol.capnp import WorkerManagerCommand


def extract_desired_count(
    requests: List[WorkerManagerCommand.DesiredTaskConcurrencyRequest], own_capabilities: AbstractSet[str]
) -> int:
    """Return the desired worker count for this provisioner from a declarative scaling command.

    Sums taskConcurrency across all requests that own_capabilities serve, see `serves()`.
    An empty capability set in a request acts as a wildcard that matches any provisioner.
    Returns 0 if no request matches.
    """
    total = 0
    for request in requests:
        if serves(own_capabilities, set(request.capabilities)):
            total += request.taskConcurrency
    return total


def serves(own_capabilities: AbstractSet[str], requested_capabilities: AbstractSet[str]) -> bool:
    return requested_capabilities <= own_capabilities
