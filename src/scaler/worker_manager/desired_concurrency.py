from __future__ import annotations

from typing import TYPE_CHECKING, Dict, List

if TYPE_CHECKING:
    from scaler.protocol.capnp import WorkerManagerCommand


def extract_desired_count(
    requests: List[WorkerManagerCommand.DesiredTaskConcurrencyRequest], own_capabilities: Dict[str, int]
) -> int:
    """Return the desired worker count for this provisioner from a declarative scaling command.

    Sums taskConcurrency across all requests that own_capabilities serve, see `serves()`.
    An empty capability set in a request acts as a wildcard that matches any provisioner.
    Returns 0 if no request matches.
    """
    total = 0
    for request in requests:
        request_capabilities = {entry.name: entry.value for entry in request.capabilities}
        if serves(own_capabilities, request_capabilities):
            total += request.taskConcurrency
    return total


def serves(own_capabilities: Dict[str, int], requested_capabilities: Dict[str, int]) -> bool:
    """Whether a unit serves a request: it offers every requested capability name, whatever the values."""
    return requested_capabilities.keys() <= own_capabilities.keys()
