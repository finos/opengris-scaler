import dataclasses
import enum
from abc import ABC, abstractmethod
from typing import Hashable, List

from scaler.protocol.capnp import UnitCounts, WorkerManagerCommand
from scaler.utility.capability import FrozenCapabilities
from scaler.utility.mixins import Looper, Reporter

UnitHandle = Hashable  # opaque to the controller: each provisioner picks its own type


class HelloAnswer(enum.Enum):
    admit = enum.auto()
    refuse = enum.auto()
    ask_again = enum.auto()  # create in flight: no handle yet, so the unit says hello again


@dataclasses.dataclass(frozen=True)
class UnitControllerStatus:
    """What a worker manager reports to its parent in each heartbeat."""

    max_task_concurrency: int  # NO_LIMIT = unlimited
    capabilities: FrozenCapabilities
    active_task_concurrency: int
    assigned_tasks: int
    units: UnitCounts


class UnitController(Looper, Reporter):
    """The units of a worker manager: the runner passes it every message about them, and asks it what each unit does.

    It sends no message itself: the runner answers each unit heartbeat from the state the controller keeps.
    """

    @abstractmethod
    def on_command(self, requests: List[WorkerManagerCommand.DesiredTaskConcurrencyRequest]) -> None:
        """The parent asks for these task concurrencies, each for the tasks that need its capabilities."""
        raise NotImplementedError()

    @abstractmethod
    def on_unit_heartbeat(self, unit_id: str, active_task_concurrency: int, assigned_tasks: int) -> None:
        raise NotImplementedError()

    @abstractmethod
    def on_unit_hello(self, unit_id: str) -> HelloAnswer:
        """The unit asks to serve: it dials the scheduler only once admitted."""
        raise NotImplementedError()

    @abstractmethod
    def on_unit_draining(self, unit_id: str) -> None:
        """The unit drains on its own, such as one its platform retires: it serves no more, and exits once drained."""
        raise NotImplementedError()

    @abstractmethod
    def on_unit_disconnect(self, unit_id: str) -> None:
        """The unit is about to exit."""
        raise NotImplementedError()

    @abstractmethod
    def is_unit_serving(self, unit_id: str) -> bool:
        """False for a unit that must drain: one told to, or one this controller does not know."""
        raise NotImplementedError()

    @abstractmethod
    def is_unit_active(self, unit_id: str) -> bool:
        """True for an admitted unit that serves."""
        raise NotImplementedError()

    @abstractmethod
    def get_unit_task_concurrency(self, unit_id: str) -> int:
        """The task concurrency a serving unit runs: always that of a whole unit."""
        raise NotImplementedError()

    @abstractmethod
    def get_connected_unit_ids(self) -> List[str]:
        """The units that sent a heartbeat and that a message can reach."""
        raise NotImplementedError()

    @abstractmethod
    def get_status(self) -> UnitControllerStatus:
        raise NotImplementedError()

    @abstractmethod
    def begin_shutdown(self) -> None:
        """Drain every unit and ignore new commands. A repeated call does nothing."""
        raise NotImplementedError()

    @abstractmethod
    def is_shutting_down(self) -> bool:
        raise NotImplementedError()

    @abstractmethod
    async def wait_until_shut_down(self) -> None:
        """Return once the shutdown has begun and the fleet is gone."""
        raise NotImplementedError()

    @abstractmethod
    async def terminate(self) -> None:
        """The worker manager exits now: release what must not outlive it."""
        raise NotImplementedError()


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
