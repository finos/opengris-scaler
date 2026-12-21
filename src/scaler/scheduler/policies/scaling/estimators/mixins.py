from abc import ABC, abstractmethod

from scaler.scheduler.types import Capset, ClusterState


class ScalingEstimator(ABC):
    """Estimates the cluster-wide desired worker from cluster state."""

    @abstractmethod
    def update(self, cluster_state: ClusterState) -> None:
        """Receive new cluster state; may use it for later estimation."""
        raise NotImplementedError()

    @abstractmethod
    def estimate(self, capabilities: Capset = frozenset()) -> int:
        """Return the cluster-wide desired worker count for `capabilities` (empty: generic tasks)."""
        raise NotImplementedError()
