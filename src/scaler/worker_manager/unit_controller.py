import asyncio
import dataclasses
import enum
import functools
import logging
import math
import time
import uuid
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, assert_never

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import Link, Span, Status, StatusCode
from typing_extensions import override

from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import (
    NO_LIMIT,
    WORKER_MANAGER_MAX_RESTART_BACKOFF_DOUBLINGS,
    WORKER_MANAGER_RESTART_BACKOFF_SECONDS,
    WORKER_MANAGER_UNIT_STABLE_SECONDS,
)
from scaler.config.types.capability import CapabilitiesConfig
from scaler.protocol.capnp import UnitCounts, WorkerManagerCommand
from scaler.utility.cooldown import Cooldown
from scaler.utility.otel.semantic_conventions import (
    UNIT_ABANDONED_EVENT,
    UNIT_CREATED_EVENT,
    UNIT_ID_ATTRIBUTE,
    WORKER_MANAGER_CREATE_UNIT_SPAN,
    WORKER_MANAGER_DESTROY_UNIT_SPAN,
    WORKER_MANAGER_DRAIN_UNIT_SPAN,
)
from scaler.worker_manager.desired_concurrency import extract_desired_count
from scaler.worker_manager.mixins import (
    HelloAnswer,
    UnitController,
    UnitControllerStatus,
    UnitHandle,
    UnitLiveness,
    UnitProvisioner,
)

logger = logging.getLogger(__name__)

tracer = trace.get_tracer(__name__)


class UnitState(enum.Enum):
    creating = enum.auto()  # create call in flight, no handle yet
    abandoned = enum.auto()  # create call in flight, destroyed once it returns
    pending = enum.auto()  # created, waiting for the unit's hello
    active = enum.auto()  # admitted: serving, and the only state a unit talks to the scheduler in
    draining = enum.auto()  # told to drain at its next message, or already draining; never serves again
    stopping = enum.auto()  # to destroy, no destroy call in flight
    destroying = enum.auto()  # destroy call in flight


class ControllerPhase(enum.Enum):
    running = enum.auto()  # creates and drains toward the desired task concurrency
    shutting_down = enum.auto()  # creates nothing, drains every unit
    terminating = enum.auto()  # creates nothing, destroys every unit now, gives a failed destroy up


@dataclasses.dataclass
class Unit:
    unit_id: str
    handle: Optional[UnitHandle]  # None until create_unit returns: while creating or abandoned
    state: UnitState
    state_since: float  # time.monotonic()
    active_task_concurrency: int = 0  # task slots the unit reported
    assigned_tasks: int = 0  # queued and running tasks the unit reported
    drain_deadline: Optional[float] = None  # time.monotonic(); None while draining without a deadline
    last_heartbeat: Optional[float] = None  # time.monotonic(); None until the first heartbeat
    # a link to the scaling decision a shed unit stops for; none for a lost unit or a shutdown
    stop_links: List[Link] = dataclasses.field(default_factory=list)
    # from the create call to the unit's admission, so it covers the unit's boot; None once ended
    create_span: Optional[Span] = None
    # from shedding the unit until it leaves draining; None once ended
    drain_span: Optional[Span] = None


class ProvisionerUnitController(UnitController):
    """The only owner of the fleet of a worker manager: creates, supervises, drains, and destroys its units.

    Every unit has the capabilities and the size of the provisioner's.
    Every provisioner call runs in the background, so a slow cloud API never stops the routine.

    A unit is supervised by its messages: its hello asks to serve, its heartbeat says it works, UnitDraining says it
    drains on its own, and its disconnect notification says it is gone.
    A unit that sends no heartbeat, such as a deadlocked worker, is lost.
    A unit that its provisioner sees die, such as a killed local process, is lost at once.

    A unit talks to the scheduler only once admitted, so a unit that is not active holds no task. A unit shed before its
    admission is destroyed without a drain, and refused if it says hello first.
    """

    def __init__(
        self,
        provisioner: UnitProvisioner,
        capabilities: CapabilitiesConfig,
        worker_manager_config: WorkerManagerConfig,
        restart_backoff_seconds: float = WORKER_MANAGER_RESTART_BACKOFF_SECONDS,
    ) -> None:
        self._provisioner = provisioner
        self._capabilities = capabilities
        self._scale_down_cooldown = Cooldown(worker_manager_config.scale_down_cooldown_seconds)
        self._unit_timeout_seconds = worker_manager_config.unit_timeout_seconds
        self._drain_timeout_seconds = worker_manager_config.drain_timeout_seconds
        self._restart_backoff_seconds = restart_backoff_seconds
        self._phase = ControllerPhase.running

        self._desired_task_concurrency = 0
        # the span that last changed the desired concurrency: each create or destroy reconciling toward it links to it
        self._desired_change_links: List[Link] = _links_to_current_span()
        self._units: Dict[str, Unit] = {}  # in creation order

        # The event loop keeps only a weak reference to a task: without this set, a provisioner call could be
        # collected mid-flight and leak the resource it was creating. A call leaves it only after its done
        # callback ran, so terminate() never sees it empty while a follow-up call is about to start.
        self._tasks: Set[asyncio.Task[Any]] = set()
        self._shut_down = asyncio.Event()  # set once is_shut_down() holds

        self._consecutive_unit_losses = 0
        self._create_not_before = 0.0  # time.monotonic()

    @override
    def on_command(self, requests: List[WorkerManagerCommand.DesiredTaskConcurrencyRequest]) -> None:
        self.set_desired_task_concurrency(extract_desired_count(requests, self._capabilities.capabilities))

    def set_desired_task_concurrency(self, task_concurrency: int) -> None:
        if task_concurrency != self._desired_task_concurrency:
            logger.info(f"desired task concurrency changed: {self._desired_task_concurrency} -> {task_concurrency}")
            self._desired_change_links = _links_to_current_span()
        self._desired_task_concurrency = task_concurrency

    @override
    def on_unit_heartbeat(self, unit_id: str, active_task_concurrency: int, assigned_tasks: int) -> None:
        unit = self._units.get(unit_id)
        if unit is None:
            return

        now = time.monotonic()
        unit.last_heartbeat = now
        unit.active_task_concurrency = active_task_concurrency
        unit.assigned_tasks = assigned_tasks

        if self._is_stable(unit, now):
            self._consecutive_unit_losses = 0

    @override
    def on_unit_hello(self, unit_id: str) -> HelloAnswer:
        """Admit a created unit, and refuse one that must not serve."""
        unit = self._units.get(unit_id)
        if unit is None:
            return HelloAnswer.refuse

        match unit.state:
            case UnitState.creating:
                return HelloAnswer.ask_again
            case UnitState.pending:
                logger.info(f"unit {unit_id!r} is active")
                self._set_state(unit, UnitState.active)
                return HelloAnswer.admit
            case UnitState.active:
                return HelloAnswer.admit  # a repeat hello
            case UnitState.abandoned | UnitState.draining | UnitState.stopping | UnitState.destroying:
                return HelloAnswer.refuse
            case _:
                assert_never(unit.state)

    @override
    def on_unit_disconnect(self, unit_id: str) -> None:
        """The unit is about to exit: destroy what it runs on now. A unit that still serves is lost."""
        unit = self._units.get(unit_id)
        if unit is None or unit.state in (UnitState.stopping, UnitState.destroying) or unit.handle is None:
            return

        if unit.state == UnitState.draining:
            logger.info(f"unit {unit_id!r} finished its drain")
        else:
            logger.warning(f"unit {unit_id!r} exited on its own from state {unit.state.name}")
            self._on_unit_lost(unit)
        self._set_state(unit, UnitState.stopping)

    @override
    def on_unit_draining(self, unit_id: str) -> None:
        """Shed the unit, which replaces it without a loss."""
        unit = self._units.get(unit_id)
        if unit is None or not self.is_unit_serving(unit_id):
            return  # a repeat, or a unit already shed

        logger.info(f"unit {unit_id!r} drains on its own from state {unit.state.name}")
        self._shed(unit)

    @override
    def is_unit_serving(self, unit_id: str) -> bool:
        unit = self._units.get(unit_id)
        return unit is not None and unit.state in (UnitState.creating, UnitState.pending, UnitState.active)

    @override
    def is_unit_active(self, unit_id: str) -> bool:
        unit = self._units.get(unit_id)
        return unit is not None and unit.state == UnitState.active

    @override
    def get_unit_task_concurrency(self, unit_id: str) -> int:
        return self._provisioner.task_concurrency_per_unit()

    @override
    def begin_shutdown(self) -> None:
        """Drain every unit, create no more, and ignore new desired counts. A repeated call does nothing."""
        if self._phase != ControllerPhase.running:
            return

        logger.info(f"shutting down: draining {len(self._units)} unit(s)")
        self._phase = ControllerPhase.shutting_down
        self._set_if_shut_down()

    @override
    def is_shutting_down(self) -> bool:
        """True once begin_shutdown() or terminate() was called: no unit is created again."""
        return self._phase != ControllerPhase.running

    def is_shut_down(self) -> bool:
        """True once shutdown has begun, no unit remains, and no provisioner call is in flight."""
        return self.is_shutting_down() and not self._units and not self._tasks

    @override
    async def wait_until_shut_down(self) -> None:
        await self._shut_down.wait()

    @override
    def get_connected_unit_ids(self) -> List[str]:
        """The units that sent a heartbeat and are not being destroyed: the ones a message can reach."""
        return [
            unit.unit_id
            for unit in self._units_in(UnitState.pending, UnitState.active, UnitState.draining)
            if unit.last_heartbeat is not None
        ]

    @override
    def get_status(self) -> UnitControllerStatus:
        max_units = self._provisioner.max_units()
        max_task_concurrency = (
            NO_LIMIT if max_units == NO_LIMIT else max_units * self._provisioner.task_concurrency_per_unit()
        )

        active = self._units_in(UnitState.active)
        return UnitControllerStatus(
            max_task_concurrency=max_task_concurrency,
            capabilities=self._capabilities.capabilities,
            active_task_concurrency=sum(unit.active_task_concurrency for unit in active),
            assigned_tasks=sum(unit.assigned_tasks for unit in self._units.values()),
            units=UnitCounts(
                creating=len(self._units_in(UnitState.creating)),
                pending=len(self._units_in(UnitState.pending)),
                active=len(active),
                draining=len(self._units_in(UnitState.draining)),
                abandoned=len(self._units_in(UnitState.abandoned)),
                stopping=len(self._units_in(UnitState.stopping, UnitState.destroying)),
            ),
        )

    @override
    async def routine(self) -> None:
        self._sweep_ended_units()
        self._sweep_silent_units()
        self._sweep_drains()
        self._reconcile()
        self._drive_destroys()

    @override
    async def terminate(self) -> None:
        """Destroy every unit without a drain: a created one now, one still being created as soon as its create returns.

        A create can take minutes, such as an ORB request polled for its instance, and the process may be killed.
        """
        self._phase = ControllerPhase.terminating
        for unit in self._units_in(UnitState.creating):
            self._set_state(unit, UnitState.abandoned)
        for unit in self._units_in(UnitState.pending, UnitState.active, UnitState.draining):
            self._set_state(unit, UnitState.stopping, drain_error="destroyed before its drain finished")
        self._drive_destroys()

        while self._tasks:
            logger.info(f"waiting for {len(self._tasks)} provisioner call(s) in flight")
            await asyncio.wait(set(self._tasks))

    def _on_unit_lost(self, unit: Unit) -> None:
        """Count a unit lost before it was stable toward the crash-loop backoff; a stable unit's loss resets it."""
        if self._is_stable(unit, time.monotonic()):
            self._consecutive_unit_losses = 0
            return

        self._consecutive_unit_losses += 1
        doublings = min(self._consecutive_unit_losses - 1, WORKER_MANAGER_MAX_RESTART_BACKOFF_DOUBLINGS)
        backoff_seconds = self._restart_backoff_seconds * 2**doublings
        self._create_not_before = time.monotonic() + backoff_seconds
        logger.warning(f"{self._consecutive_unit_losses} consecutive unit loss(es): no create for {backoff_seconds}s")

    def _sweep_ended_units(self) -> None:
        """Destroy each unit that its provisioner saw end, such as a killed local process: it sends nothing again."""
        for unit in self._units_in(UnitState.pending, UnitState.active, UnitState.draining):
            liveness = self._provisioner.check_unit_liveness(unit.handle)
            match liveness:
                case UnitLiveness.alive:
                    continue
                case UnitLiveness.exited:
                    self.on_unit_disconnect(unit.unit_id)  # the same as its notification, whichever arrives first
                case UnitLiveness.died:
                    logger.warning(f"unit {unit.unit_id!r} died from state {unit.state.name}, destroying it")
                    if unit.state != UnitState.draining:
                        self._on_unit_lost(unit)
                    self._set_state(unit, UnitState.stopping, drain_error="died while draining")
                case _:
                    assert_never(liveness)

    def _sweep_silent_units(self) -> None:
        """Destroy each unit that exists but sent no heartbeat in time. A silent unit that serves counts as lost."""
        now = time.monotonic()
        for unit in self._units_in(UnitState.pending, UnitState.active, UnitState.draining):
            if not self._is_silent(unit, now):
                continue

            logger.warning(
                f"unit {unit.unit_id!r} sent no heartbeat in time from state {unit.state.name}, destroying it"
            )
            if unit.state != UnitState.draining:
                self._on_unit_lost(unit)
            self._set_state(unit, UnitState.stopping, drain_error="sent no heartbeat while draining")

    def _is_stable(self, unit: Unit, now: float) -> bool:
        return unit.state == UnitState.active and now - unit.state_since > WORKER_MANAGER_UNIT_STABLE_SECONDS

    def _is_silent(self, unit: Unit, now: float) -> bool:
        if unit.last_heartbeat is None:
            return now - unit.state_since > self._provisioner.startup_timeout_seconds()
        return now - unit.last_heartbeat > self._unit_timeout_seconds

    def _sweep_drains(self) -> None:
        """Destroy each unit whose drain passed its deadline."""
        now = time.monotonic()
        for unit in self._units_in(UnitState.draining):
            if unit.drain_deadline is not None and now >= unit.drain_deadline:
                drain_error = f"did not drain in {self._drain_timeout_seconds}s"
                logger.warning(f"unit {unit.unit_id!r} {drain_error}, destroying it")
                self._set_state(unit, UnitState.stopping, drain_error=drain_error)

    def _reconcile(self) -> None:
        """Create or drain units until the supply matches the desired task concurrency.

        Draining, stopping, and destroying units are not supply: counting them would drain one more unit at every
        routine while a long drain runs.
        """
        per_unit = self._provisioner.task_concurrency_per_unit()
        desired_units = math.ceil(self._desired_task_concurrency / per_unit)
        if self.is_shutting_down():
            desired_units = 0
        elif self._provisioner.max_units() != -1:
            desired_units = min(desired_units, self._provisioner.max_units())

        supply = len(self._units_in(UnitState.creating, UnitState.pending, UnitState.active))
        if supply <= desired_units:
            self._scale_down_cooldown.reset()
            for _ in range(desired_units - supply):
                self._dispatch_create()
            return

        # Anchors to the first scale-down request in the streak, so a scale-down that keeps being asked for is
        # honored once the cooldown elapses, even if the requested count changes meanwhile. A shutdown does not wait.
        self._scale_down_cooldown.start_if_not_running()
        if self._scale_down_cooldown.remaining_seconds() is not None and not self.is_shutting_down():
            return

        self._scale_down_cooldown.reset()
        for unit in self._select_units_to_shed(supply - desired_units):
            unit.stop_links = [] if self.is_shutting_down() else self._desired_change_links
            self._shed(unit)

    def _shed(self, unit: Unit) -> None:
        """Drain an active unit. Destroy one not admitted at once: it never dialed the scheduler, so holds no task."""
        match unit.state:
            case UnitState.creating:
                logger.info(f"abandoning unit {unit.unit_id!r}: it is destroyed once its create returns")
                self._set_state(unit, UnitState.abandoned)
            case UnitState.pending:
                logger.info(f"destroying unit {unit.unit_id!r}: it was never admitted")
                self._set_state(unit, UnitState.stopping)
            case UnitState.active:
                logger.info(f"draining unit {unit.unit_id!r} (assigned_tasks={unit.assigned_tasks})")
                self._set_state(unit, UnitState.draining)
                unit.drain_span = tracer.start_span(
                    WORKER_MANAGER_DRAIN_UNIT_SPAN,
                    context=Context(),
                    links=unit.stop_links,
                    attributes={UNIT_ID_ATTRIBUTE: unit.unit_id},
                )
                if self._drain_timeout_seconds != NO_LIMIT:
                    margin_seconds = self._provisioner.drain_deadline_margin_seconds()
                    unit.drain_deadline = unit.state_since + self._drain_timeout_seconds + margin_seconds
            case UnitState.abandoned | UnitState.draining | UnitState.stopping | UnitState.destroying:
                raise AssertionError(
                    f"unit {unit.unit_id!r} is not supply, so it cannot be shed from {unit.state.name}"
                )
            case _:
                assert_never(unit.state)

    def _dispatch_create(self) -> None:
        """Add a pending unit and create it in the background, unless the crash-loop backoff is active."""
        if self.is_shutting_down() or time.monotonic() < self._create_not_before:
            return

        unit = Unit(unit_id=uuid.uuid4().hex, handle=None, state=UnitState.creating, state_since=time.monotonic())
        self._units[unit.unit_id] = unit
        logger.info(f"creating unit {unit.unit_id!r}")
        # a trace of its own: the controller creates on its own schedule, also to replace a lost unit
        unit.create_span = tracer.start_span(
            WORKER_MANAGER_CREATE_UNIT_SPAN,
            context=Context(),
            links=self._desired_change_links,
            attributes={UNIT_ID_ATTRIBUTE: unit.unit_id},
        )
        # the task copies the current context, so create_unit runs under the span and passes it to the unit
        with trace.use_span(unit.create_span, end_on_exit=False):
            self._start_task(self._provisioner.create_unit(unit.unit_id), functools.partial(self._on_create_done, unit))

    def _on_create_done(self, unit: Unit, task: asyncio.Task[UnitHandle]) -> None:
        error = _failure_of(task)
        if error is not None:
            assert unit.create_span is not None, "the create span stays open until the create returns"
            _end_span(unit.create_span, error)
            unit.create_span = None
            logger.error(f"failed to create unit {unit.unit_id!r}: {error!r}")
            self._units.pop(unit.unit_id, None)
            self._on_unit_lost(unit)
            return

        unit.handle = task.result()
        assert unit.create_span is not None, "the create span stays open until the create returns"
        unit.create_span.add_event(UNIT_CREATED_EVENT)
        match unit.state:
            case UnitState.creating:
                self._set_state(unit, UnitState.pending)
            case UnitState.abandoned:
                self._set_state(unit, UnitState.stopping)
                self._drive_destroys()
            case UnitState.pending | UnitState.active | UnitState.draining | UnitState.stopping | UnitState.destroying:
                raise AssertionError(f"unit {unit.unit_id!r} cannot be {unit.state.name} before its create returns")
            case _:
                assert_never(unit.state)

    def _drive_destroys(self) -> None:
        """Destroy each stopping unit, and retry each destroy that failed."""
        for unit in self._units_in(UnitState.stopping):
            assert unit.handle is not None, "only a created unit can stop"
            self._set_state(unit, UnitState.destroying)
            span = tracer.start_span(
                WORKER_MANAGER_DESTROY_UNIT_SPAN,
                context=Context(),
                links=unit.stop_links,
                attributes={UNIT_ID_ATTRIBUTE: unit.unit_id},
            )
            with trace.use_span(span, end_on_exit=False):
                self._start_task(
                    self._provisioner.destroy_unit(unit.handle), functools.partial(self._on_destroy_done, unit, span)
                )

    def _on_destroy_done(self, unit: Unit, span: Span, task: asyncio.Task[None]) -> None:
        error = _failure_of(task)
        _end_span(span, error)

        if error is not None and self._phase == ControllerPhase.terminating:
            logger.error(f"failed to destroy unit {unit.unit_id!r}: {error!r}")
            self._units.pop(unit.unit_id, None)
            return
        if error is not None:
            logger.error(f"failed to destroy unit {unit.unit_id!r}, retrying: {error!r}")
            self._set_state(unit, UnitState.stopping)
            return

        self._units.pop(unit.unit_id, None)
        logger.info(f"destroyed unit {unit.unit_id!r}")

    def _start_task(self, call: Awaitable[Any], on_done: Callable[[asyncio.Task[Any]], None]) -> None:
        task = asyncio.ensure_future(call)
        self._tasks.add(task)
        task.add_done_callback(functools.partial(self._on_task_done, on_done))

    def _on_task_done(self, on_done: Callable[[asyncio.Task[Any]], None], task: asyncio.Task[Any]) -> None:
        """Run `on_done` before forgetting `task`, so a call it starts is in flight before this one leaves."""
        try:
            on_done(task)
        finally:
            self._tasks.discard(task)
            self._set_if_shut_down()

    def _set_if_shut_down(self) -> None:
        if self.is_shut_down():
            self._shut_down.set()

    def _select_units_to_shed(self, count: int) -> List[Unit]:
        """The `count` units that hold the least work: the units not admitted yet, newest first, then the active units
        with the fewest assigned tasks.

        Emptying whole units, rather than one worker from each, is what releases a resource that costs money.
        """
        not_admitted_newest_first = list(reversed(self._units_in(UnitState.creating, UnitState.pending)))
        least_loaded_first = sorted(
            self._units_in(UnitState.active), key=lambda unit: (unit.assigned_tasks, unit.state_since)
        )
        return (not_admitted_newest_first + least_loaded_first)[:count]

    def _set_state(self, unit: Unit, state: UnitState, drain_error: Optional[str] = None) -> None:
        """Move `unit` to `state`; `drain_error` says why a drain that ends here did not finish."""
        if state == UnitState.abandoned and unit.create_span is not None:
            unit.create_span.add_event(UNIT_ABANDONED_EVENT)
        if state in (UnitState.active, UnitState.stopping) and unit.create_span is not None:
            _end_create_span(unit.create_span, state)
            unit.create_span = None
        if unit.state == UnitState.draining and state != UnitState.draining and unit.drain_span is not None:
            if drain_error is not None:
                unit.drain_span.set_status(Status(StatusCode.ERROR, drain_error))
            unit.drain_span.end()
            unit.drain_span = None
        unit.state = state
        unit.state_since = time.monotonic()

    def _units_in(self, *states: UnitState) -> List[Unit]:
        """The units whose state is one of `states`, in creation order."""
        return [unit for unit in self._units.values() if unit.state in states]


def _failure_of(task: asyncio.Task[Any]) -> Optional[BaseException]:
    if task.cancelled():
        return asyncio.CancelledError()
    return task.exception()


def _links_to_current_span() -> List[Link]:
    """A link to the current span, when there is one."""
    span_context = trace.get_current_span().get_span_context()
    return [Link(span_context)] if span_context.is_valid else []


def _end_create_span(span: Span, state: UnitState) -> None:
    """End a unit's create span as it is admitted (active) or stops before its admission."""
    if state != UnitState.active:
        span.set_status(Status(StatusCode.ERROR, f"unit {state.name} before its admission"))
    span.end()


def _end_span(span: Span, error: Optional[BaseException]) -> None:
    if error is not None:
        span.record_exception(error)
        span.set_status(Status(StatusCode.ERROR, type(error).__name__))
    span.end()
