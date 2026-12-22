import asyncio
import unittest
from typing import Dict, List, Set
from unittest import mock
from unittest.mock import patch

from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from typing_extensions import override

from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import NO_LIMIT, WORKER_MANAGER_UNIT_STABLE_SECONDS
from scaler.config.types.address import AddressConfig
from scaler.config.types.capability import CapabilitiesConfig
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.worker_manager import unit_controller
from scaler.worker_manager.mixins import HelloAnswer, UnitHandle, UnitLiveness, UnitProvisioner
from scaler.worker_manager.unit_controller import ProvisionerUnitController, UnitState
from tests.utility.utility import logging_test_name

TASK_CONCURRENCY_PER_UNIT = 2
RESTART_BACKOFF_SECONDS = 60
DRAIN_TIMEOUT_SECONDS = 60
FROZEN_MONOTONIC_SECONDS = 1000.0
ZERO_DRAIN_TIMEOUT_SECONDS = 0
DRAIN_DEADLINE_MARGIN_SECONDS = 31
UNIT_TIMEOUT_SECONDS = 60
STARTUP_TIMEOUT_SECONDS = 60


class _FakeProvisioner(UnitProvisioner):
    """Units that exist until destroyed; each create or destroy waits for its release event while held."""

    def __init__(self, max_units: int = -1, drain_deadline_margin_seconds: int = 0) -> None:
        self._max_units = max_units
        self._drain_deadline_margin_seconds = drain_deadline_margin_seconds
        self.existing: Set[str] = set()
        self.ended: Dict[str, UnitLiveness] = {}  # how each unit that ended did, as its provisioner saw it
        self.created: List[str] = []
        self.destroyed: List[str] = []
        self.fail_creates = False
        self.fail_destroys = False
        self.hold_creates = False
        self.create_releases: Dict[str, asyncio.Event] = {}  # one per held create, in the order they started
        self.destroy_calls = 0
        self.hold_destroys = False
        self.release_destroys = asyncio.Event()

    async def create_unit(self, unit_id: str) -> UnitHandle:
        if self.hold_creates:
            await self.create_releases.setdefault(unit_id, asyncio.Event()).wait()
        if self.fail_creates:
            raise RuntimeError("no capacity")
        self.created.append(unit_id)
        self.existing.add(unit_id)
        return unit_id

    def release_creates(self) -> None:
        for release in self.create_releases.values():
            release.set()

    async def destroy_unit(self, handle: UnitHandle) -> None:
        self.destroy_calls += 1
        if self.hold_destroys:
            await self.release_destroys.wait()
        if self.fail_destroys:
            raise RuntimeError("api error")
        assert isinstance(handle, str)
        self.destroyed.append(handle)
        self.existing.discard(handle)

    def check_unit_liveness(self, handle: UnitHandle) -> UnitLiveness:
        assert isinstance(handle, str)
        return self.ended.get(handle, UnitLiveness.alive)

    def max_units(self) -> int:
        return self._max_units

    def task_concurrency_per_unit(self) -> int:
        return TASK_CONCURRENCY_PER_UNIT

    def startup_timeout_seconds(self) -> int:
        return STARTUP_TIMEOUT_SECONDS

    def drain_deadline_margin_seconds(self) -> int:
        return self._drain_deadline_margin_seconds


class TestProvisionerUnitController(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.provisioner = _FakeProvisioner()
        self.controller = self.__make_controller(self.provisioner)

    @staticmethod
    def __make_controller(
        provisioner: UnitProvisioner,
        scale_down_cooldown_seconds: float = 0,
        drain_timeout_seconds: int = DRAIN_TIMEOUT_SECONDS,
    ) -> ProvisionerUnitController:
        worker_manager_config = WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"),
            worker_manager_id=WorkerManagerID(b"manager"),
            scale_down_cooldown_seconds=scale_down_cooldown_seconds,
            unit_timeout_seconds=UNIT_TIMEOUT_SECONDS,
            drain_timeout_seconds=drain_timeout_seconds,
        )
        return ProvisionerUnitController(
            provisioner, CapabilitiesConfig(), worker_manager_config, restart_backoff_seconds=RESTART_BACKOFF_SECONDS
        )

    def __record_spans(self) -> InMemorySpanExporter:
        """Route the controller's spans to an in-memory exporter, and give the test a tracer for parent spans."""
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        self.decision_tracer = provider.get_tracer(__name__)
        patcher = mock.patch.object(unit_controller, "tracer", provider.get_tracer(unit_controller.__name__))
        patcher.start()
        self.addCleanup(patcher.stop)
        return exporter

    @staticmethod
    def __spans_named(exporter: InMemorySpanExporter, name: str) -> List[ReadableSpan]:
        return [span for span in exporter.get_finished_spans() if span.name == name]

    async def __tick(self, controller: ProvisionerUnitController) -> None:
        """Run one routine, then let the provisioner calls it started finish."""
        await controller.routine()
        for _ in range(3):
            await asyncio.sleep(0)

    def __hello_all(self, controller: ProvisionerUnitController, provisioner: _FakeProvisioner) -> None:
        """Every unit that exists says hello."""
        for unit_id in provisioner.existing:
            controller.on_unit_hello(unit_id)

    def __heartbeat_all(self, controller: ProvisionerUnitController, provisioner: _FakeProvisioner) -> None:
        """Every unit that exists sends one heartbeat."""
        for unit_id in provisioner.existing:
            controller.on_unit_heartbeat(unit_id, TASK_CONCURRENCY_PER_UNIT, assigned_tasks=0)

    def __silence(self, unit_id: str) -> None:
        """Make the unit's last heartbeat older than the unit timeout."""
        unit = self.controller._units[unit_id]
        assert unit.last_heartbeat is not None
        unit.last_heartbeat -= UNIT_TIMEOUT_SECONDS + 1

    def __states(self, controller: ProvisionerUnitController) -> Dict[UnitState, int]:
        states: Dict[UnitState, int] = {}
        for unit in controller._units.values():
            states[unit.state] = states.get(unit.state, 0) + 1
        return states

    async def test_creates_enough_units_for_the_desired_task_concurrency(self) -> None:
        self.controller.set_desired_task_concurrency(5)
        await self.__tick(self.controller)
        self.assertEqual(len(self.provisioner.created), 3)

    async def test_max_units_caps_the_fleet(self) -> None:
        provisioner = _FakeProvisioner(max_units=2)
        controller = self.__make_controller(provisioner)
        controller.set_desired_task_concurrency(100)
        await self.__tick(controller)
        self.assertEqual(len(provisioner.created), 2)

    async def test_a_create_in_flight_counts_as_supply(self) -> None:
        """A slow create does not make the next routine create another unit."""
        self.provisioner.hold_creates = True
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.creating: 1})

        self.provisioner.release_creates()
        await self.__tick(self.controller)
        self.__hello_all(self.controller, self.provisioner)
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.created, list(self.controller._units))
        self.assertEqual(self.__states(self.controller), {UnitState.active: 1})

    async def test_a_unit_becomes_active_on_its_hello(self) -> None:
        """Existing is not enough, and neither is a heartbeat: a unit that never says hello stays pending."""
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.pending: 1})

        self.__heartbeat_all(self.controller, self.provisioner)
        self.assertEqual(self.__states(self.controller), {UnitState.pending: 1})

        self.__hello_all(self.controller, self.provisioner)
        self.assertEqual(self.__states(self.controller), {UnitState.active: 1})

    async def test_a_hello_that_beats_its_create_waits_for_the_next_one(self) -> None:
        """An active unit always has a handle, so a unit is admitted only once its create returned."""
        self.provisioner.hold_creates = True
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        (unit_id,) = self.provisioner.create_releases

        self.assertEqual(self.controller.on_unit_hello(unit_id), HelloAnswer.ask_again)
        self.assertEqual(self.__states(self.controller), {UnitState.creating: 1})

        self.provisioner.release_creates()
        await self.__tick(self.controller)
        self.assertEqual(self.controller.on_unit_hello(unit_id), HelloAnswer.admit)
        self.assertEqual(self.controller.on_unit_hello(unit_id), HelloAnswer.admit, "a repeat hello is admitted again")
        self.assertTrue(self.controller.is_unit_active(unit_id))

    async def test_a_unit_that_never_sends_a_heartbeat_is_destroyed_after_the_startup_timeout(self) -> None:
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        (unit_id,) = self.controller._units
        self.controller._units[unit_id].state_since -= STARTUP_TIMEOUT_SECONDS + 1

        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 1)

    async def test_a_silent_active_unit_is_destroyed_and_counts_as_lost(self) -> None:
        """A unit that exists but stopped sending heartbeats, such as a deadlocked worker, is replaced."""
        (unit_id,) = await self.__active_units(1)
        self.__silence(unit_id)

        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 1)

        self.controller._create_not_before = 0
        await self.__tick(self.controller)
        self.assertEqual(len(self.provisioner.created), 2)

    async def test_a_silent_draining_unit_is_destroyed_before_its_deadline_without_backoff(self) -> None:
        (unit_id,) = await self.__active_units(1)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)
        self.__silence(unit_id)

        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 0)

    async def test_a_unit_that_sends_heartbeats_is_not_silent(self) -> None:
        (unit_id,) = await self.__active_units(1)
        self.__silence(unit_id)
        self.__heartbeat_all(self.controller, self.provisioner)

        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [])

    async def test_a_lost_unit_is_removed_and_replaced_after_the_backoff(self) -> None:
        (lost_unit_id,) = await self.__active_units(1)
        self.__silence(lost_unit_id)

        await self.__tick(self.controller)
        self.assertNotIn(lost_unit_id, self.controller._units)
        self.assertEqual(self.provisioner.created, [lost_unit_id], "the backoff holds the replacement back")

        self.controller._create_not_before = 0
        await self.__tick(self.controller)
        self.assertEqual(len(self.provisioner.created), 2)

    async def test_a_heartbeat_from_a_unit_stable_for_a_while_resets_the_backoff(self) -> None:
        """A unit that stays active proves the unit recipe works, so earlier losses stop doubling the backoff."""
        (unit_id,) = await self.__active_units(1)
        self.controller._consecutive_unit_losses = 3

        self.__heartbeat_all(self.controller, self.provisioner)
        self.assertEqual(self.controller._consecutive_unit_losses, 3, "a unit just made active proves nothing yet")

        self.controller._units[unit_id].state_since -= WORKER_MANAGER_UNIT_STABLE_SECONDS + 1
        self.__heartbeat_all(self.controller, self.provisioner)
        self.assertEqual(self.controller._consecutive_unit_losses, 0)

    async def test_losing_stable_units_replaces_them_without_a_backoff(self) -> None:
        """Stable units lost together, such as a spot reclaim, are not a crash loop."""
        unit_ids = await self.__active_units(3)
        for unit_id in unit_ids:
            self.controller._units[unit_id].state_since -= WORKER_MANAGER_UNIT_STABLE_SECONDS + 1
            self.__silence(unit_id)

        await self.__tick(self.controller)

        self.assertEqual(len(self.provisioner.created), 6, "the replacements are created on the same routine")
        self.assertEqual(self.controller._consecutive_unit_losses, 0)

    async def test_a_failed_create_leaves_no_unit_and_arms_the_backoff(self) -> None:
        self.provisioner.fail_creates = True
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        self.assertEqual(self.controller._units, {})

        self.provisioner.fail_creates = False
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.created, [])

    async def __active_units(self, count: int) -> List[str]:
        self.controller.set_desired_task_concurrency(count * TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        self.__hello_all(self.controller, self.provisioner)
        self.__heartbeat_all(self.controller, self.provisioner)
        return list(self.controller._units)

    async def test_scale_down_sheds_a_unit_not_admitted_before_an_active_one(self) -> None:
        """A scaling policy can lower the count while a new unit boots: the active unit keeps its tasks."""
        (active_unit_id,) = await self.__active_units(1)
        self.controller.set_desired_task_concurrency(2 * TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        (new_unit_id,) = set(self.controller._units) - {active_unit_id}

        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)

        self.assertTrue(self.controller.is_unit_active(active_unit_id))
        self.assertFalse(self.controller.is_unit_serving(new_unit_id))
        self.assertEqual(self.provisioner.destroyed, [new_unit_id], "a unit not admitted holds no task")

    async def test_a_unit_shed_while_its_create_is_in_flight_is_destroyed_as_soon_as_its_create_returns(self) -> None:
        """The destroy needs the handle the create returns, and waits for no routine once it has it."""
        self.provisioner.hold_creates = True
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        (unit_id,) = self.provisioner.create_releases

        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.abandoned: 1})
        self.assertEqual(self.controller.on_unit_hello(unit_id), HelloAnswer.refuse)
        self.assertEqual(self.provisioner.destroy_calls, 0)

        self.provisioner.release_creates()
        for _ in range(3):
            await asyncio.sleep(0)
        self.assertEqual(self.provisioner.destroyed, [unit_id])

    async def test_scale_down_drains_the_least_occupied_units(self) -> None:
        busy, idle, half = await self.__active_units(3)
        self.controller.on_unit_heartbeat(busy, TASK_CONCURRENCY_PER_UNIT, assigned_tasks=2)
        self.controller.on_unit_heartbeat(half, TASK_CONCURRENCY_PER_UNIT, assigned_tasks=1)

        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)

        self.assertFalse(self.controller.is_unit_serving(idle))
        self.assertFalse(self.controller.is_unit_serving(half))
        self.assertTrue(self.controller.is_unit_serving(busy))
        self.assertEqual(self.provisioner.destroyed, [], "a drain destroys nothing")

    async def test_a_draining_unit_is_not_supply(self) -> None:
        """A long drain does not make each routine drain one more unit."""
        await self.__active_units(2)
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        for _ in range(3):
            await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.active: 1, UnitState.draining: 1})

    async def test_a_drain_past_its_deadline_destroys_the_unit(self) -> None:
        (unit_id,) = await self.__active_units(1)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)

        self.controller._units[unit_id].drain_deadline = 0
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])

    async def test_a_drain_deadline_adds_the_provisioner_margin(self) -> None:
        """A unit that ends its own fleet's drain gets the provisioner's margin past the drain timeout."""
        self.provisioner = _FakeProvisioner(drain_deadline_margin_seconds=DRAIN_DEADLINE_MARGIN_SECONDS)
        self.controller = self.__make_controller(self.provisioner)
        (unit_id,) = await self.__active_units(1)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)

        unit = self.controller._units[unit_id]
        self.assertEqual(unit.drain_deadline, unit.state_since + DRAIN_TIMEOUT_SECONDS + DRAIN_DEADLINE_MARGIN_SECONDS)

    async def test_a_drain_whose_deadline_is_now_destroys_the_unit(self) -> None:
        """A deadline equal to the clock has passed: Windows reads the same monotonic time for about 15 ms."""
        (unit_id,) = await self.__active_units(1)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)

        self.controller._units[unit_id].drain_deadline = FROZEN_MONOTONIC_SECONDS
        with patch.object(unit_controller.time, "monotonic", return_value=FROZEN_MONOTONIC_SECONDS):
            await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])

    async def test_a_drain_without_a_deadline_lasts_until_the_unit_finishes(self) -> None:
        self.controller = self.__make_controller(self.provisioner, drain_timeout_seconds=NO_LIMIT)
        (unit_id,) = await self.__active_units(1)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)

        self.controller._units[unit_id].state_since -= 365 * 24 * 3600  # a year of draining
        self.__heartbeat_all(self.controller, self.provisioner)
        await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.draining: 1})
        self.assertEqual(self.provisioner.destroyed, [])

        self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])

    async def test_a_zero_drain_timeout_destroys_a_shed_unit_at_the_next_routine(self) -> None:
        """A drain timeout of 0 is a deadline already passed: the unit is told to drain, then destroyed."""
        self.controller = self.__make_controller(self.provisioner, drain_timeout_seconds=ZERO_DRAIN_TIMEOUT_SECONDS)
        busy, idle = await self.__active_units(2)
        self.controller.on_unit_heartbeat(busy, TASK_CONCURRENCY_PER_UNIT, assigned_tasks=1)

        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        self.assertFalse(self.controller.is_unit_serving(idle))
        self.assertEqual(self.provisioner.destroyed, [], "the unit hears its drain first")

        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [idle])
        self.assertEqual(self.__states(self.controller), {UnitState.active: 1})
        self.assertEqual(self.controller._consecutive_unit_losses, 0, "a shed unit is not a loss")

    async def test_a_unit_that_reports_its_fleet_gone_is_destroyed(self) -> None:
        (unit_id,) = await self.__active_units(1)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)

        self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 0, "a finished drain is not a loss")

    async def test_a_unit_that_drains_on_its_own_is_replaced_at_once_and_is_no_loss(self) -> None:
        """A unit its platform retires keeps its running tasks while its replacement starts, as a unit shed does."""
        (unit_id,) = await self.__active_units(1)
        self.controller.on_unit_heartbeat(unit_id, TASK_CONCURRENCY_PER_UNIT, assigned_tasks=1)

        self.controller.on_unit_draining(unit_id)
        await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.draining: 1, UnitState.pending: 1})
        self.assertIsNotNone(self.controller._units[unit_id].drain_deadline, "the drain timeout applies")
        self.assertEqual(self.provisioner.destroyed, [])

        self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 0)

    async def test_a_unit_not_admitted_that_drains_on_its_own_is_destroyed_at_once(self) -> None:
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        (unit_id,) = self.controller._units

        self.controller.on_unit_draining(unit_id)
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id], "a unit not admitted holds no task")
        self.assertEqual(self.controller._consecutive_unit_losses, 0)

    async def test_a_repeated_draining_message_changes_nothing(self) -> None:
        """A unit sends UnitDraining with every heartbeat of its drain."""
        (unit_id,) = await self.__active_units(1)
        self.controller.on_unit_draining(unit_id)
        unit = self.controller._units[unit_id]
        state_since = unit.state_since

        self.controller.on_unit_draining(unit_id)
        self.controller.on_unit_draining("unknown")
        self.assertEqual((unit.state, unit.state_since), (UnitState.draining, state_since))

    async def test_a_unit_that_exits_while_serving_is_destroyed_and_counts_as_lost(self) -> None:
        """A disconnect notification from a unit nobody told to drain means it gave up on its own."""
        (unit_id,) = await self.__active_units(1)

        self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertNotIn(unit_id, self.controller._units)
        self.assertEqual(self.controller._consecutive_unit_losses, 1)

    async def test_a_unit_that_its_provisioner_saw_die_is_destroyed_at_once_and_counts_as_lost(self) -> None:
        """A killed local process sends nothing: the unit timeout would replace it only after a long wait."""
        (unit_id,) = await self.__active_units(1)

        self.provisioner.ended[unit_id] = UnitLiveness.died
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 1)

    async def test_a_draining_unit_that_died_is_logged_as_dead_and_not_as_drained(self) -> None:
        """A unit killed mid-drain, such as by the OOM killer, ended its tasks: no log may read as a finished drain."""
        (unit_id,) = await self.__active_units(1)
        self.controller.on_unit_heartbeat(unit_id, TASK_CONCURRENCY_PER_UNIT, assigned_tasks=1)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)

        self.provisioner.ended[unit_id] = UnitLiveness.died
        with self.assertLogs(unit_controller.logger, "INFO") as logs:
            await self.__tick(self.controller)
        self.assertTrue(any(f"unit {unit_id!r} died from state draining" in line for line in logs.output))
        self.assertFalse(any("finished its drain" in line for line in logs.output))
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 0, "a unit already shed is not a loss")

    async def test_a_drained_unit_seen_to_exit_before_its_notification_finished_its_drain(self) -> None:
        """A unit notifies, then exits: a busy manager can see the exit first, and it must not read as a death."""
        (unit_id,) = await self.__active_units(1)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)

        self.provisioner.ended[unit_id] = UnitLiveness.exited
        with self.assertLogs(unit_controller.logger, "INFO") as logs:
            await self.__tick(self.controller)
        self.assertTrue(any(f"unit {unit_id!r} finished its drain" in line for line in logs.output))
        self.assertFalse(any(line.startswith("WARNING") for line in logs.output))

        self.controller.on_unit_disconnect(unit_id)  # the notification, late
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 0)

    async def test_an_unknown_unit_is_not_serving(self) -> None:
        self.assertFalse(self.controller.is_unit_serving("unknown"))

    async def test_shutdown_drains_every_unit_and_ignores_new_counts(self) -> None:
        units = await self.__active_units(2)
        self.controller.begin_shutdown()
        self.controller.set_desired_task_concurrency(10 * TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.draining: 2})
        self.assertFalse(self.controller.is_shut_down())

        for unit_id in units:
            self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)
        self.assertTrue(self.controller.is_shut_down())
        self.assertEqual(len(self.provisioner.created), 2)

    async def test_shutdown_destroys_units_not_admitted_without_waiting_for_their_boot(self) -> None:
        """A unit not admitted holds no task: a created one is destroyed at once, one being created once it is."""
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        (created_unit_id,) = self.provisioner.created
        self.provisioner.hold_creates = True
        self.controller.set_desired_task_concurrency(2 * TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        (creating_unit_id,) = self.provisioner.create_releases
        self.assertEqual(self.__states(self.controller), {UnitState.pending: 1, UnitState.creating: 1})

        self.controller.begin_shutdown()
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [created_unit_id])
        self.assertEqual(self.__states(self.controller), {UnitState.abandoned: 1})

        self.provisioner.release_creates()
        await self.__tick(self.controller)
        await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroyed, [created_unit_id, creating_unit_id])
        self.assertEqual(self.controller._consecutive_unit_losses, 0)
        self.assertTrue(self.controller.is_shut_down())

    async def test_a_unit_being_destroyed_is_never_admitted(self) -> None:
        """A hello from a unit whose destroy is in flight leaves it out of service, so it is refused."""
        self.provisioner.hold_destroys = True
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        self.controller.begin_shutdown()
        await self.__tick(self.controller)
        (unit_id,) = self.provisioner.created

        self.assertEqual(self.controller.on_unit_hello(unit_id), HelloAnswer.refuse)
        self.assertEqual(self.__states(self.controller), {UnitState.destroying: 1})
        self.assertFalse(self.controller.is_unit_serving(unit_id))

    async def test_scale_down_waits_for_the_cooldown(self) -> None:
        controller = self.__make_controller(self.provisioner, scale_down_cooldown_seconds=60)
        controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(controller)
        self.__hello_all(controller, self.provisioner)

        controller.set_desired_task_concurrency(0)
        await self.__tick(controller)
        self.assertEqual(self.provisioner.destroyed, [])

    async def test_a_failed_destroy_is_retried(self) -> None:
        await self.__active_units(1)

        self.provisioner.fail_destroys = True
        (unit_id,) = self.controller._units
        self.controller.set_desired_task_concurrency(0)
        self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.stopping: 1})

        self.provisioner.fail_destroys = False
        await self.__tick(self.controller)
        self.assertEqual(self.controller._units, {})
        self.assertEqual(len(self.provisioner.destroyed), 1)

    async def test_a_shed_units_destroy_span_starts_its_own_trace_linked_to_the_scale_down_decision(self) -> None:
        exporter = self.__record_spans()
        (unit_id,) = await self.__active_units(1)

        with self.decision_tracer.start_as_current_span("decision") as decision:
            self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)
        self.controller.on_unit_disconnect(unit_id)  # the drain finished
        await self.__tick(self.controller)

        (destroy,) = self.__spans_named(exporter, "scaler.worker_manager.destroy_unit")
        assert destroy.attributes is not None
        self.assertEqual(destroy.attributes["scaler.unit.id"], unit_id)
        self.assertIsNone(destroy.parent)
        self.assertEqual([link.context for link in destroy.links], [decision.get_span_context()])
        self.assertEqual(destroy.status.status_code, StatusCode.UNSET)

    async def test_a_drain_is_a_span_linked_to_the_scale_down_decision_until_the_unit_disconnects(self) -> None:
        """Between shedding a unit and destroying it, the drain is its own span, ending OK once the unit drained."""
        exporter = self.__record_spans()
        (unit_id,) = await self.__active_units(1)

        with self.decision_tracer.start_as_current_span("decision") as decision:
            self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)
        self.assertEqual(self.__spans_named(exporter, "scaler.worker_manager.drain_unit"), [])

        self.controller.on_unit_disconnect(unit_id)  # the drain finished
        (drain,) = self.__spans_named(exporter, "scaler.worker_manager.drain_unit")
        assert drain.attributes is not None
        self.assertEqual(drain.attributes["scaler.unit.id"], unit_id)
        self.assertIsNone(drain.parent)
        self.assertEqual([link.context for link in drain.links], [decision.get_span_context()])
        self.assertEqual(drain.status.status_code, StatusCode.UNSET)

    async def test_a_drain_past_its_deadline_ends_its_span_with_an_error(self) -> None:
        self.controller = self.__make_controller(self.provisioner, drain_timeout_seconds=ZERO_DRAIN_TIMEOUT_SECONDS)
        exporter = self.__record_spans()
        await self.__active_units(1)

        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)
        await self.__tick(self.controller)

        (drain,) = self.__spans_named(exporter, "scaler.worker_manager.drain_unit")
        self.assertEqual(drain.status.status_code, StatusCode.ERROR)
        assert drain.status.description is not None
        self.assertIn("did not drain", drain.status.description)

    async def test_a_shutdown_drain_has_no_link_to_the_last_scaling_decision(self) -> None:
        """The shutdown, not the decision that last set the desired concurrency, is why the unit drains."""
        exporter = self.__record_spans()
        with self.decision_tracer.start_as_current_span("decision"):
            (unit_id,) = await self.__active_units(1)

        self.controller.begin_shutdown()
        await self.__tick(self.controller)
        self.controller.on_unit_disconnect(unit_id)  # the drain finished
        await self.__tick(self.controller)

        (drain,) = self.__spans_named(exporter, "scaler.worker_manager.drain_unit")
        (destroy,) = self.__spans_named(exporter, "scaler.worker_manager.destroy_unit")
        self.assertEqual(list(drain.links), [])
        self.assertEqual(list(destroy.links), [])

    async def test_a_lost_units_destroy_span_starts_its_own_trace_with_no_link(self) -> None:
        exporter = self.__record_spans()
        with self.decision_tracer.start_as_current_span("decision"):
            (unit_id,) = await self.__active_units(1)

        self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)

        (destroy,) = self.__spans_named(exporter, "scaler.worker_manager.destroy_unit")
        self.assertIsNone(destroy.parent)
        self.assertEqual(list(destroy.links), [])

    async def test_create_spans_start_their_own_traces_linked_to_the_decision_they_reconcile_toward(self) -> None:
        """A scale-up's create and the later replacement of its lost unit each get a trace, both linked to it."""
        exporter = self.__record_spans()
        with self.decision_tracer.start_as_current_span("decision") as decision:
            (unit_id,) = await self.__active_units(1)

        self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)
        self.controller._create_not_before = 0  # skip the crash-loop backoff
        await self.__tick(self.controller)
        self.__hello_all(self.controller, self.provisioner)

        first, replacement = self.__spans_named(exporter, "scaler.worker_manager.create_unit")
        for create in (first, replacement):
            self.assertIsNone(create.parent)
            self.assertEqual([link.context for link in create.links], [decision.get_span_context()])
        assert first.context is not None and replacement.context is not None
        self.assertNotEqual(first.context.trace_id, replacement.context.trace_id)

    async def test_each_destroy_attempt_is_a_span_and_a_failed_one_records_the_error(self) -> None:
        exporter = self.__record_spans()
        (unit_id,) = await self.__active_units(1)

        self.provisioner.fail_destroys = True
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)
        self.controller.on_unit_disconnect(unit_id)  # the drain finished
        await self.__tick(self.controller)
        self.provisioner.fail_destroys = False
        await self.__tick(self.controller)

        failed, succeeded = self.__spans_named(exporter, "scaler.worker_manager.destroy_unit")
        self.assertEqual(failed.status.status_code, StatusCode.ERROR)
        self.assertEqual([event.name for event in failed.events], ["exception"])
        self.assertEqual(succeeded.status.status_code, StatusCode.UNSET)
        self.assertEqual(failed.parent, succeeded.parent)

    async def test_a_create_span_lasts_until_the_units_admission(self) -> None:
        exporter = self.__record_spans()
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        self.assertEqual(self.__spans_named(exporter, "scaler.worker_manager.create_unit"), [])

        self.__hello_all(self.controller, self.provisioner)
        (create,) = self.__spans_named(exporter, "scaler.worker_manager.create_unit")
        self.assertEqual(create.status.status_code, StatusCode.UNSET)
        self.assertEqual([event.name for event in create.events], ["created"])

    async def test_a_unit_shed_while_its_create_is_in_flight_records_it_on_its_create_span(self) -> None:
        """The create span shows the shed, then the create returning, and ends as an error: the unit never served."""
        exporter = self.__record_spans()
        self.provisioner.hold_creates = True
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)

        self.provisioner.release_creates()
        await self.__tick(self.controller)

        (create,) = self.__spans_named(exporter, "scaler.worker_manager.create_unit")
        self.assertEqual(create.status.status_code, StatusCode.ERROR)
        self.assertEqual([event.name for event in create.events], ["abandoned", "created"])

    async def test_a_failed_create_ends_its_span_with_the_error(self) -> None:
        exporter = self.__record_spans()
        self.provisioner.fail_creates = True
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)

        (create,) = self.__spans_named(exporter, "scaler.worker_manager.create_unit")
        self.assertEqual(create.status.status_code, StatusCode.ERROR)
        self.assertEqual([event.name for event in create.events], ["exception"])

    async def test_a_unit_never_admitted_ends_its_create_span_with_an_error(self) -> None:
        exporter = self.__record_spans()
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        (unit_id,) = self.controller._units

        self.controller.on_unit_disconnect(unit_id)
        (create,) = self.__spans_named(exporter, "scaler.worker_manager.create_unit")
        self.assertEqual(create.status.status_code, StatusCode.ERROR)

    async def test_status_counts_a_unit_whose_destroy_fails_as_stopping(self) -> None:
        """A unit the provisioner fails to destroy still shows in the status, so the manager never reads as empty."""
        await self.__active_units(1)

        self.provisioner.fail_destroys = True
        (unit_id,) = self.controller._units
        self.controller.set_desired_task_concurrency(0)
        self.controller.on_unit_disconnect(unit_id)
        await self.__tick(self.controller)

        units = self.controller.get_status().units
        self.assertEqual((units.pending, units.active, units.draining, units.stopping), (0, 0, 0, 1))

    async def test_status_counts_a_unit_before_its_create_returns_apart_from_a_created_one(self) -> None:
        """A create in flight counts as creating, one shed meanwhile as abandoned, and a created unit as pending."""
        self.provisioner.hold_creates = True
        self.controller.set_desired_task_concurrency(2 * TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        units = self.controller.get_status().units
        self.assertEqual((units.creating, units.abandoned, units.pending), (2, 0, 0))

        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        units = self.controller.get_status().units
        self.assertEqual((units.creating, units.abandoned, units.pending), (1, 1, 0))

        self.provisioner.release_creates()
        await self.__tick(self.controller)
        units = self.controller.get_status().units
        self.assertEqual((units.creating, units.abandoned, units.pending), (0, 0, 1))

    async def test_a_slow_destroy_is_not_started_again(self) -> None:
        (unit_id,) = await self.__active_units(1)

        self.provisioner.hold_destroys = True
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)
        self.controller.on_unit_disconnect(unit_id)  # the drain finished
        for _ in range(3):
            await self.__tick(self.controller)
        self.assertEqual(self.provisioner.destroy_calls, 1)
        self.assertEqual(self.__states(self.controller), {UnitState.destroying: 1})

        self.provisioner.release_destroys.set()
        await self.__tick(self.controller)
        self.assertEqual(self.controller._units, {})
        self.assertEqual(self.provisioner.destroy_calls, 1)

    async def test_terminate_destroys_every_unit_including_one_still_being_created(self) -> None:
        """A slow create, such as an OCI instance polled until ACTIVE, does not hold back destroying the others."""
        (serving_unit_id,) = await self.__active_units(1)

        self.provisioner.hold_creates = True
        self.controller.set_desired_task_concurrency(2 * TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)

        terminate = asyncio.ensure_future(self.controller.terminate())
        for _ in range(3):
            await asyncio.sleep(0)
        self.assertEqual(self.provisioner.destroyed, [serving_unit_id], "destroyed while the create is in flight")

        self.provisioner.release_creates()
        await terminate

        self.assertEqual(sorted(self.provisioner.destroyed), sorted(self.provisioner.created))
        self.assertEqual(len(self.provisioner.destroyed), 2)
        self.assertEqual(self.controller._units, {})

    async def test_terminate_destroys_each_unit_as_soon_as_its_own_create_returns(self) -> None:
        """A fast create is not held back by a slow one, such as an ORB request still polled for its instance."""
        self.provisioner.hold_creates = True
        self.controller.set_desired_task_concurrency(2 * TASK_CONCURRENCY_PER_UNIT)
        await self.__tick(self.controller)
        fast_unit_id, _slow_unit_id = self.provisioner.create_releases

        terminate = asyncio.ensure_future(self.controller.terminate())
        self.provisioner.create_releases[fast_unit_id].set()
        for _ in range(5):
            await asyncio.sleep(0)
        self.assertEqual(self.provisioner.destroyed, [fast_unit_id], "destroyed while the slow create is in flight")

        self.provisioner.release_creates()
        await terminate
        self.assertEqual(sorted(self.provisioner.destroyed), sorted(self.provisioner.created))
        self.assertEqual(self.controller._units, {})

    async def test_terminate_ends_when_a_destroy_fails(self) -> None:
        """terminate() gives a failed destroy up rather than retrying it until the process is killed."""
        await self.__active_units(1)
        self.provisioner.fail_destroys = True

        await asyncio.wait_for(self.controller.terminate(), timeout=1)

        self.assertEqual(self.provisioner.destroy_calls, 1)
        self.assertEqual(self.controller._units, {})

    async def test_a_finished_call_stays_in_flight_until_its_done_callback_ran(self) -> None:
        """terminate() waits while a call is in flight, so it never misses a destroy that a create's callback starts."""
        in_flight_during_callback: List[bool] = []

        async def call() -> None:
            return None

        self.controller._start_task(
            call(), lambda task: in_flight_during_callback.append(task in self.controller._tasks)
        )
        for _ in range(3):
            await asyncio.sleep(0)

        self.assertEqual(in_flight_during_callback, [True])
        self.assertEqual(self.controller._tasks, set())

    async def test_terminate_creates_no_unit_when_a_unit_disconnects_while_it_runs(self) -> None:
        """A disconnect during terminate() reaches routine(), as the runner sends it, and starts no replacement."""
        unit_ids = await self.__active_units(2)
        self.provisioner.hold_destroys = True

        terminate = asyncio.ensure_future(self.controller.terminate())
        await asyncio.sleep(0)
        for unit_id in unit_ids:
            self.controller.on_unit_disconnect(unit_id)
            await self.controller.routine()
        self.provisioner.release_destroys.set()
        await terminate

        self.assertEqual(sorted(self.provisioner.created), sorted(unit_ids))
        self.assertEqual(self.provisioner.existing, set())
        self.assertEqual(self.controller._units, {})

    async def test_terminate_waits_for_a_destroy_in_flight_instead_of_repeating_it(self) -> None:
        (unit_id,) = await self.__active_units(1)
        self.provisioner.hold_destroys = True
        self.controller.set_desired_task_concurrency(0)
        await self.__tick(self.controller)
        self.controller.on_unit_disconnect(unit_id)  # the drain finished
        await self.__tick(self.controller)
        self.assertEqual(self.__states(self.controller), {UnitState.destroying: 1})

        terminate = asyncio.ensure_future(self.controller.terminate())
        await asyncio.sleep(0)
        self.provisioner.release_destroys.set()
        await terminate

        self.assertEqual(self.provisioner.destroy_calls, 1)
        self.assertEqual(self.provisioner.destroyed, [unit_id])
        self.assertEqual(self.controller._units, {})
