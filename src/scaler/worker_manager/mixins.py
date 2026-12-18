import enum
from abc import ABC, abstractmethod
from typing import Hashable

UnitHandle = Hashable  # opaque to the controller: each provisioner picks its own type


class UnitLiveness(enum.Enum):
    """What a provisioner sees of a unit it created and has not destroyed, without asking the unit."""

    alive = enum.auto()  # no end seen
    exited = enum.auto()  # ran its own shutdown, the same as its disconnect notification
    died = enum.auto()  # killed or crashed: it sends nothing again


class UnitProvisioner(ABC):
    """The mechanics of one kind of unit: the resource a worker manager creates and destroys as one act.

    A provisioner is stateless. It keeps no record of its units: the unit controller stores each handle and passes it
    back.
    """

    @abstractmethod
    async def create_unit(self, unit_id: str) -> UnitHandle:
        """Allocate one unit that identifies itself as `unit_id`, and return what destroy needs."""
        raise NotImplementedError()

    @abstractmethod
    async def destroy_unit(self, handle: UnitHandle) -> None:
        """Release the unit, and return once it is gone."""
        raise NotImplementedError()

    @abstractmethod
    def check_unit_liveness(self, handle: UnitHandle) -> UnitLiveness:
        """Checks the unit without asking it. Called every routine tick: must not block."""
        raise NotImplementedError()

    @abstractmethod
    def max_units(self) -> int:
        """The most units this provisioner may run, -1 for no limit."""
        raise NotImplementedError()

    @abstractmethod
    def task_concurrency_per_unit(self) -> int:
        raise NotImplementedError()

    @abstractmethod
    def startup_timeout_seconds(self) -> int:
        """How long a new unit may take to send its first heartbeat before it counts as lost."""
        raise NotImplementedError()

    @abstractmethod
    def drain_deadline_margin_seconds(self) -> int:
        """How long a draining unit may outlive the drain timeout to end its own fleet's drain by force."""
        raise NotImplementedError()
