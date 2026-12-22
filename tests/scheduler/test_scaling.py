import multiprocessing
import os
import signal
import sys
import time
import unittest
from typing import List, Optional, Tuple
from unittest.mock import AsyncMock, MagicMock, patch

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from typing_extensions import override

from scaler import Client
from scaler.cluster.object_storage_server import ObjectStorageServerProcess
from scaler.cluster.scheduler import SchedulerProcess
from scaler.config.common.logging import LoggingConfig
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import NO_LIMIT
from scaler.config.defaults import (
    DEFAULT_CLIENT_TIMEOUT_SECONDS,
    DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
    DEFAULT_HARD_PROCESSOR_SUSPEND,
    DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
    DEFAULT_IO_THREADS,
    DEFAULT_LOAD_BALANCE_INTERVAL_SECONDS,
    DEFAULT_LOAD_BALANCE_TRIGGER_TIMES,
    DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
    DEFAULT_WORKER_DEATH_TIMEOUT,
    DEFAULT_WORKER_TIMEOUT_SECONDS,
    TASKS_PER_WORKER,
)
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.section.scheduler import PolicyConfig
from scaler.config.types.address import AddressConfig
from scaler.config.types.capability import CapabilitiesConfig
from scaler.protocol.capnp import (
    Resource,
    ScalingManagerStatus,
    Task,
    UnitCounts,
    WorkerHeartbeat,
    WorkerManagerCommand,
    WorkerManagerHeartbeat,
    WorkerState,
)
from scaler.scheduler.controllers import worker_manager_controller
from scaler.scheduler.controllers.worker_manager_controller import WorkerManagerController
from scaler.scheduler.policies.scaling.capability import CapabilityScalingPolicy
from scaler.scheduler.policies.scaling.static import StaticScalingPolicy
from scaler.scheduler.policies.scaling.types import WorkerManagerBounds
from scaler.scheduler.policies.scaling.utility import build_cluster_state
from scaler.scheduler.policies.scaling.vanilla import VanillaScalingPolicy
from scaler.scheduler.policies.scaling.waterfall import WaterfallRule, WaterfallScalingPolicy
from scaler.scheduler.policies.utility import create_scaling_policy
from scaler.scheduler.types import WorkerManagerInfo
from scaler.utility.identifiers import ClientID, ObjectID, TaskID, WorkerID, WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.utility.otel.semantic_conventions import DESIRED_TASK_CONCURRENCY_ATTRIBUTE, SCHEDULER_SCALING_DECISION_SPAN
from tests.utility.utility import logging_test_name


class TestScaling(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        # port 0: each process binds a port the OS picks and reports it from wait_until_ready
        self.scheduler_address = "tcp://127.0.0.1:0"
        self.object_storage_address = AddressConfig.from_string("tcp://127.0.0.1:0")

    @unittest.skipIf(
        sys.platform == "win32",
        "Declarative scale-down destroys workers mid-test with Process.terminate(), which on POSIX sends "
        "SIGTERM so the worker sends WorkerDisconnectNotification on shutdown. On Windows terminate() is "
        "TerminateProcess, so any scaled-down worker is killed without notice and the scheduler waits ~60s "
        "for heartbeat timeout. The scaling policy logic itself is covered by test_vanilla_scaling.py.",
    )
    def test_scaling_basic(self) -> None:
        object_storage = ObjectStorageServerProcess(
            bind_address=self.object_storage_address,
            identity="ObjectStorageServer",
            logging_paths=("/dev/stdout",),
            logging_config_file=None,
            logging_level="INFO",
        )
        object_storage.start()
        object_storage_address = object_storage.wait_until_ready()

        scheduler = SchedulerProcess(
            bind_address=AddressConfig.from_string(self.scheduler_address),
            object_storage_address=object_storage_address,
            advertised_object_storage_address=None,
            monitor_address=None,
            policy=PolicyConfig(policy_content="allocate=even_load; scaling=vanilla"),
            io_threads=DEFAULT_IO_THREADS,
            client_timeout_seconds=DEFAULT_CLIENT_TIMEOUT_SECONDS,
            worker_timeout_seconds=DEFAULT_WORKER_TIMEOUT_SECONDS,
            load_balance_interval_seconds=DEFAULT_LOAD_BALANCE_INTERVAL_SECONDS,
            load_balance_trigger_times=DEFAULT_LOAD_BALANCE_TRIGGER_TIMES,
            protected=False,
            event_loop="builtin",
            logging_paths=("/dev/stdout",),
            logging_config_file=None,
            logging_level="INFO",
        )
        scheduler.start()
        scheduler_address = repr(scheduler.wait_until_ready().bind_address)

        manager_process = multiprocessing.get_context("spawn").Process(
            target=_run_native_worker_manager, args=(scheduler_address,)
        )
        manager_process.start()

        with Client(scheduler_address) as client:
            client.map(time.sleep, [0.1] * 100)

        os.kill(scheduler.pid, signal.SIGINT)
        scheduler.join()

        object_storage.kill()
        object_storage.join()

        manager_process.terminate()
        manager_process.join()

    @unittest.skipIf(
        sys.platform == "win32",
        "See test_scaling_basic: declarative scale-down has no graceful path on Windows. "
        "Capability policy logic is covered by test_capability_scaling.py.",
    )
    def test_capability_scaling_basic(self) -> None:
        """Test that capability scaling starts workers with the correct capabilities."""
        object_storage = ObjectStorageServerProcess(
            bind_address=self.object_storage_address,
            identity="ObjectStorageServer",
            logging_paths=("/dev/stdout",),
            logging_config_file=None,
            logging_level="INFO",
        )
        object_storage.start()
        object_storage_address = object_storage.wait_until_ready()

        scheduler = SchedulerProcess(
            bind_address=AddressConfig.from_string(self.scheduler_address),
            object_storage_address=object_storage_address,
            advertised_object_storage_address=None,
            monitor_address=None,
            io_threads=DEFAULT_IO_THREADS,
            client_timeout_seconds=DEFAULT_CLIENT_TIMEOUT_SECONDS,
            worker_timeout_seconds=DEFAULT_WORKER_TIMEOUT_SECONDS,
            load_balance_interval_seconds=DEFAULT_LOAD_BALANCE_INTERVAL_SECONDS,
            load_balance_trigger_times=DEFAULT_LOAD_BALANCE_TRIGGER_TIMES,
            protected=False,
            policy=PolicyConfig(policy_content="allocate=even_load; scaling=capability"),
            event_loop="builtin",
            logging_paths=("/dev/stdout",),
            logging_config_file=None,
            logging_level="INFO",
        )
        scheduler.start()
        scheduler_address = repr(scheduler.wait_until_ready().bind_address)

        manager_process = multiprocessing.get_context("spawn").Process(
            target=_run_native_worker_manager, args=(scheduler_address,)
        )
        manager_process.start()

        with Client(scheduler_address) as client:
            # Submit tasks without capabilities (should work like vanilla)
            client.map(time.sleep, [0.1] * 50)

        os.kill(scheduler.pid, signal.SIGINT)
        scheduler.join()

        object_storage.kill()
        object_storage.join()

        manager_process.terminate()
        manager_process.join()


class TestScalingStringParsing(unittest.TestCase):
    def test_a_colon_without_an_argument_is_refused(self) -> None:
        """`name:` is a missing argument, not the bare name."""
        for scaling in ["static:", "vanilla:", "capability:"]:
            with self.subTest(scaling=scaling):
                with self.assertRaises(ValueError):
                    create_scaling_policy(scaling)

    def test_only_ascii_digits_are_counts(self) -> None:
        """Unicode digits are refused with the parser's message, not converted or crashed on in `int()`."""
        for scaling in ["static:\u00b2", "static:\u0663", "static[a:\u00b2]", "vanilla[a:\u0663]"]:
            with self.subTest(scaling=scaling):
                with self.assertRaisesRegex(ValueError, "is not a non-negative task concurrency"):
                    create_scaling_policy(scaling)

    def test_whitespace_around_separators_is_ignored(self) -> None:
        """Spaces around the name, the argument, and the entries parse the same as none."""
        static = create_scaling_policy(" static : 4 ")
        assert isinstance(static, StaticScalingPolicy)
        self.assertEqual(static._task_concurrency, 4)

        vanilla = create_scaling_policy("vanilla [native:8]")
        assert isinstance(vanilla, VanillaScalingPolicy)
        self.assertEqual(vanilla._bounds, {WorkerManagerID(b"native"): WorkerManagerBounds(8, 0)})

    def test_an_argument_with_entries_is_refused_as_such(self) -> None:
        with self.assertRaisesRegex(ValueError, "an argument or entries, not both"):
            create_scaling_policy("static:2[native:4]")

    def test_an_unknown_name_lists_the_known_ones(self) -> None:
        with self.assertRaisesRegex(ValueError, "expected one of static, vanilla, capability"):
            create_scaling_policy("nope")

    def test_unclosed_entries_report_the_expected_shape(self) -> None:
        """A missing `]` is a malformed string, whatever the policy takes."""
        for scaling in ["capability[x", "static[native:4"]:
            with self.subTest(scaling=scaling):
                with self.assertRaisesRegex(
                    ValueError, "scaling must be 'name', 'name:argument', or 'name\\[entries\\]'"
                ):
                    create_scaling_policy(scaling)

    def test_a_worker_manager_id_with_a_bracket_is_refused(self) -> None:
        for scaling in ["static[[native:4]", "vanilla[[native:8]", "static[nat]ive:4]"]:
            with self.subTest(scaling=scaling):
                with self.assertRaises(ValueError):
                    create_scaling_policy(scaling)


class TestAtCapacityEmission(unittest.TestCase):
    """Policies unconditionally emit setDesired even when the computed desired equals the
    manager's current connected worker count -- the worker manager always receives the
    authoritative desired count."""

    @override
    def setUp(self) -> None:
        setup_logger()

    def test_vanilla_at_cap_emits_current(self) -> None:
        """Vanilla: ratio asks for current+1, cap clamps to current -> emits setDesired(current)."""
        manager_id = WorkerManagerID(b"mgr")
        policy = VanillaScalingPolicy({})
        tasks = {TaskID.generate_task_id(): _create_mock_task(TaskID.generate_task_id()) for _ in range(100)}
        managed = [WorkerID(f"w{i}".encode()) for i in range(10)]
        workers = {wid: _create_mock_worker_heartbeat(queued_tasks=10) for wid in managed}
        manager_infos = {
            manager_id: WorkerManagerInfo(
                manager_id=manager_id, max_task_concurrency=10, worker_count=10, capabilities=frozenset()
            )
        }

        commands = policy.get_scaling_commands(
            worker_manager_id=manager_id, cluster_state=build_cluster_state(tasks, workers, manager_infos)
        )

        self.assertEqual(len(commands), 1)
        requests = list(commands[0].setDesiredTaskConcurrencyRequests)
        self.assertEqual(requests[0].taskConcurrency, 10)

    def test_vanilla_changes_emit(self) -> None:
        """Vanilla: when ratio's desired differs from current connected, emit."""
        manager_id = WorkerManagerID(b"mgr")
        policy = VanillaScalingPolicy({})
        tasks = {TaskID.generate_task_id(): _create_mock_task(TaskID.generate_task_id()) for _ in range(100)}
        managed = [WorkerID(b"w0")]
        workers = {wid: _create_mock_worker_heartbeat(queued_tasks=10) for wid in managed}
        manager_infos = {
            manager_id: WorkerManagerInfo(
                manager_id=manager_id, max_task_concurrency=10, worker_count=1, capabilities=frozenset()
            )
        }

        commands = policy.get_scaling_commands(
            worker_manager_id=manager_id, cluster_state=build_cluster_state(tasks, workers, manager_infos)
        )

        self.assertEqual(len(commands), 1)
        requests = list(commands[0].setDesiredTaskConcurrencyRequests)
        self.assertEqual(requests[0].taskConcurrency, 2)

    def test_capability_at_cap_emits_current(self) -> None:
        """Capability: ratio's per-capset desired equals current connected -> emits setDesired(current)."""
        manager_id = WorkerManagerID(b"mgr")
        policy = CapabilityScalingPolicy()
        # ceil(50/5) = 10 desired for gpu capset; clamp at cap=10; emits setDesired(10).
        tasks = {}
        for _ in range(50):
            tid = TaskID.generate_task_id()
            tasks[tid] = _create_mock_task(tid, {"gpu"})
        manager_infos = {
            manager_id: WorkerManagerInfo(
                manager_id=manager_id, max_task_concurrency=10, worker_count=10, capabilities=frozenset({"gpu"})
            )
        }

        commands = policy.get_scaling_commands(
            worker_manager_id=manager_id, cluster_state=build_cluster_state(tasks, {}, manager_infos)
        )

        self.assertEqual(len(commands), 1)
        requests = list(commands[0].setDesiredTaskConcurrencyRequests)
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0].taskConcurrency, 10)

    def test_capability_unservable_capset_emits(self) -> None:
        """Capability: a request whose capabilities aren't a subset of the manager's caps
        is still forwarded -- the policy emits the capset command regardless of serviceability."""
        manager_id = WorkerManagerID(b"mgr")
        policy = CapabilityScalingPolicy()
        task_id = TaskID.generate_task_id()
        manager_infos = {
            manager_id: WorkerManagerInfo(
                manager_id=manager_id, max_task_concurrency=10, worker_count=0, capabilities=frozenset()
            )
        }

        commands = policy.get_scaling_commands(
            worker_manager_id=manager_id,
            cluster_state=build_cluster_state({task_id: _create_mock_task(task_id, {"gpu"})}, {}, manager_infos),
        )

        self.assertEqual(len(commands), 1)
        requests = list(commands[0].setDesiredTaskConcurrencyRequests)
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0].taskConcurrency, 1)

    def test_waterfall_at_cap_emits_current(self) -> None:
        """Waterfall: when the manager is full per the priority chain, it still emits setDesired(current)."""
        manager_id = WorkerManagerID(b"mgr")
        rules = [WaterfallRule(priority=1, worker_manager_id=manager_id, max_task_concurrency=10)]
        policy = WaterfallScalingPolicy(rules)
        # ceil(100/10) = 10; cap=10; desired=10 -> emits setDesired(10).
        tasks = {TaskID.generate_task_id(): _create_mock_task(TaskID.generate_task_id()) for _ in range(100)}
        manager_infos = {
            manager_id: WorkerManagerInfo(
                manager_id=manager_id, max_task_concurrency=10, worker_count=10, capabilities=frozenset()
            )
        }

        commands = policy.get_scaling_commands(
            worker_manager_id=manager_id, cluster_state=build_cluster_state(tasks, {}, manager_infos)
        )

        self.assertEqual(len(commands), 1)
        requests = list(commands[0].setDesiredTaskConcurrencyRequests)
        self.assertEqual(requests[0].taskConcurrency, 10)


class TestWorkerManagerControllerStatus(unittest.IsolatedAsyncioTestCase):
    """Manager registration and the status WorkerManagerController.get_status reports."""

    @override
    def setUp(self) -> None:
        setup_logger()
        config_controller = MagicMock()
        scaling_policy = MagicMock()

        self.controller = WorkerManagerController(config_controller, scaling_policy)
        self.scaling_policy = scaling_policy

        self.binder = AsyncMock()
        self.task_controller = MagicMock()
        self.task_controller._task_id_to_task = dict[TaskID, Task]()
        self.worker_controller = MagicMock()
        self.worker_controller._worker_alive_since = {
            WorkerID(b"w0"): (0.0, _create_mock_worker_heartbeat()),
            WorkerID(b"w1"): (0.0, _create_mock_worker_heartbeat()),
        }

        self.controller.register(self.binder, self.task_controller, self.worker_controller)

    async def test_source_replacement_removes_ghost_manager_from_status_and_policy(self) -> None:
        """A replacement ID removes the old waterfall tier and receives its share of the target."""
        source = b"mgr-src"
        old_id = WorkerManagerID(b"old")
        new_id = WorkerManagerID(b"new")
        self.scaling_policy.get_scaling_commands.side_effect = WaterfallScalingPolicy(
            [
                WaterfallRule(priority=1, worker_manager_id=old_id, max_task_concurrency=3),
                WaterfallRule(priority=2, worker_manager_id=new_id, max_task_concurrency=3),
            ]
        ).get_scaling_commands
        self.task_controller._task_id_to_task = {
            task_id: _create_mock_task(task_id)
            for task_id in (TaskID.generate_task_id() for _ in range(3 * TASKS_PER_WORKER))
        }
        self.worker_controller.get_workers_by_manager_id.return_value = list[WorkerID]()
        await self.controller.on_heartbeat(source, _create_worker_manager_heartbeat(old_id))
        old_holder = self.controller._managers[old_id]

        async def check_registration_before_send(*args: object, **kwargs: object) -> None:
            self.assertEqual(set(self.controller._managers), {new_id})

        self.binder.send.reset_mock()
        self.binder.send.side_effect = check_registration_before_send
        await self.controller.on_heartbeat(source, _create_worker_manager_heartbeat(new_id))

        self.assertIsNot(self.controller._managers[new_id], old_holder)
        self.assertIs(self.controller._source_to_manager[source], self.controller._managers[new_id])
        self.assertEqual(set(self.controller.get_managed_workers()), {new_id})
        status = self.controller.get_status()
        self.assertEqual([detail.workerManagerID for detail in status.workerManagerDetails], [new_id])
        self.assertEqual([pair.workerManagerID for pair in status.managedWorkers], [new_id])
        cluster_state = self.scaling_policy.get_scaling_commands.call_args.kwargs["cluster_state"]
        self.assertEqual(set(cluster_state.managers), {new_id})
        (command,) = [
            call.args[1] for call in self.binder.send.call_args_list if isinstance(call.args[1], WorkerManagerCommand)
        ]
        self.assertEqual(command.setDesiredTaskConcurrencyRequests[0].taskConcurrency, 3)

    async def test_duplicate_id_rejected_before_source_registration_is_evicted(self) -> None:
        """A source cannot replace its registration with an ID owned by another source."""
        first_id = WorkerManagerID(b"first")
        second_id = WorkerManagerID(b"second")
        self.scaling_policy.get_scaling_commands.return_value = list[WorkerManagerCommand]()
        self.worker_controller.get_workers_by_manager_id.return_value = list[WorkerID]()
        await self.controller.on_heartbeat(b"first-src", _create_worker_manager_heartbeat(first_id))
        await self.controller.on_heartbeat(b"second-src", _create_worker_manager_heartbeat(second_id))
        holders = self.controller._managers.copy()
        sources = self.controller._source_to_manager.copy()
        self.binder.send.reset_mock()
        self.scaling_policy.get_scaling_commands.reset_mock()

        await self.controller.on_heartbeat(b"first-src", _create_worker_manager_heartbeat(second_id))

        self.assertEqual(self.controller._managers, holders)
        self.assertEqual(self.controller._source_to_manager, sources)
        for manager_id, holder in holders.items():
            self.assertIs(self.controller._managers[manager_id], holder)
            self.assertIs(self.controller._source_to_manager[holder.source], holder)
        self.binder.send.assert_not_awaited()
        self.scaling_policy.get_scaling_commands.assert_not_called()

    async def test_heartbeat_age_ignores_wall_clock_jumps(self) -> None:
        """Heartbeat timestamps and reported durations use monotonic seconds despite wall-clock jumps."""
        manager_id = WorkerManagerID(b"mgr-id")
        self.scaling_policy.get_scaling_commands.return_value = list[WorkerManagerCommand]()
        self.worker_controller.get_workers_by_manager_id.return_value = list[WorkerID]()

        with patch("scaler.scheduler.controllers.worker_manager_controller.time") as clock:
            clock.monotonic.return_value = 1000.0
            clock.time.return_value = 1_700_000_000.0
            await self.controller.on_heartbeat(b"mgr-src", _create_worker_manager_heartbeat(manager_id))
            self.assertEqual(self.controller._managers[manager_id].last_seen_at, 1000.0)

            for monotonic_now, wall_now, age in ((1003.75, 1_700_003_600.0, 3), (1008.25, 1_699_996_400.0, 8)):
                with self.subTest(wall_now=wall_now):
                    clock.monotonic.return_value = monotonic_now
                    clock.time.return_value = wall_now
                    (detail,) = self.controller.get_status().workerManagerDetails
                    self.assertEqual(detail.lastSeenSeconds, age)

    async def test_status_reports_the_units_of_the_latest_heartbeat(self) -> None:
        """Each heartbeat replaces the unit counts the status reports, not only the first one."""
        manager_id = WorkerManagerID(b"mgr-id")
        self.scaling_policy.get_scaling_commands.return_value = list[WorkerID]()
        self.worker_controller.get_workers_by_manager_id.return_value = list[WorkerID]()

        for pending, active, draining, stopping in ((1, 2, 3, 4), (5, 6, 7, 8)):
            units = UnitCounts(pending=pending, active=active, draining=draining, stopping=stopping)
            await self.controller.on_heartbeat(b"mgr-src", _create_worker_manager_heartbeat(manager_id, units=units))

            (detail,) = self.controller.get_status().workerManagerDetails
            reported = (detail.units.pending, detail.units.active, detail.units.draining, detail.units.stopping)
            self.assertEqual(reported, (pending, active, draining, stopping))

    async def test_heartbeat_capacity_reaches_commands_and_status(self) -> None:
        """Zero capacity heart-beats prevent bootstrap, while positive and unlimited capacity allow it."""
        manager_id = WorkerManagerID(b"mgr")
        controller = WorkerManagerController(MagicMock(), VanillaScalingPolicy({}))
        binder = AsyncMock()
        task_controller = MagicMock()
        task_ids = [TaskID.generate_task_id() for _ in range(5)]
        task_controller._task_id_to_task = {task_id: _create_mock_task(task_id) for task_id in task_ids}
        self.worker_controller._worker_alive_since = dict[WorkerID, Tuple[float, WorkerHeartbeat]]()
        self.worker_controller.get_workers_by_manager_id.return_value = list[WorkerID]()
        controller.register(binder, task_controller, self.worker_controller)

        for advertised_max, desired in ((NO_LIMIT, 1), (0, 0), (3, 1), (NO_LIMIT, 1)):
            with self.subTest(advertised_max=advertised_max):
                binder.send.reset_mock()
                holder = controller._managers.get(manager_id)
                heartbeat = _create_worker_manager_heartbeat(manager_id, max_task_concurrency=advertised_max)
                await controller.on_heartbeat(b"mgr-src", WorkerManagerHeartbeat.from_bytes(heartbeat.to_bytes()))

                if holder is not None:
                    self.assertIs(controller._managers[manager_id], holder)
                self.assertEqual(controller._managers[manager_id].max_task_concurrency, advertised_max)
                cluster_state = controller._build_cluster_state()
                self.assertEqual(cluster_state.n_tasks, len(task_ids))
                self.assertEqual(cluster_state.n_workers, 0)
                self.assertEqual(cluster_state.managers[manager_id].worker_count, 0)
                self.assertEqual(cluster_state.managers[manager_id].max_task_concurrency, advertised_max)
                (command,) = [
                    call.args[1]
                    for call in binder.send.call_args_list
                    if isinstance(call.args[1], WorkerManagerCommand)
                ]
                (request,) = command.setDesiredTaskConcurrencyRequests
                (detail,) = ScalingManagerStatus.from_bytes(controller.get_status().to_bytes()).workerManagerDetails
                self.assertEqual(detail.workerManagerID, manager_id)
                self.assertEqual((request.taskConcurrency, detail.maxTaskConcurrency), (desired, advertised_max))


class TestScalingDecisionSpan(unittest.IsolatedAsyncioTestCase):
    async def test_desired_concurrency_counts_only_the_requests_the_manager_serves(self) -> None:
        """The scaling decision span sums the requests whose capability names are a subset of the manager's."""
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        patcher = patch.object(worker_manager_controller, "tracer", provider.get_tracer(__name__))
        patcher.start()
        self.addCleanup(patcher.stop)

        scaling_policy = MagicMock()
        scaling_policy.get_scaling_commands.return_value = [
            WorkerManagerCommand(
                setDesiredTaskConcurrencyRequests=[
                    WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=3, capabilities=[]),
                    WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=5, capabilities=["gpu"]),
                    WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=7, capabilities=["fpga"]),
                ]
            )
        ]
        controller = WorkerManagerController(MagicMock(), scaling_policy)
        worker_controller = MagicMock()
        worker_controller._worker_alive_since = dict[WorkerID, Tuple[float, WorkerHeartbeat]]()
        worker_controller.get_workers_by_manager_id.return_value = list[WorkerID]()
        task_controller = MagicMock()
        task_controller._task_id_to_task = dict[TaskID, Task]()
        controller.register(AsyncMock(), task_controller, worker_controller)

        heartbeat = WorkerManagerHeartbeat(
            maxTaskConcurrency=NO_LIMIT,
            capabilities=["gpu", "linux"],
            workerManagerID=WorkerManagerID(b"mgr"),
            units=UnitCounts(),
        )
        await controller.on_heartbeat(b"mgr-src", heartbeat)

        (span,) = exporter.get_finished_spans()
        self.assertEqual(span.name, SCHEDULER_SCALING_DECISION_SPAN)
        assert span.attributes is not None
        self.assertEqual(span.attributes[DESIRED_TASK_CONCURRENCY_ATTRIBUTE], 3 + 5)


class TestManagerSnapshotsCountServingWorkers(unittest.IsolatedAsyncioTestCase):
    async def test_an_idle_waterfall_tier_does_not_replace_its_draining_workers(self) -> None:
        """A draining worker is not in a manager's worker count, so a holding tier keeps only its serving workers."""
        setup_logger()
        scaling_policy = WaterfallScalingPolicy(
            [
                WaterfallRule(priority=1, worker_manager_id=WorkerManagerID(b"burst"), max_task_concurrency=20),
                WaterfallRule(priority=2, worker_manager_id=WorkerManagerID(b"warm"), max_task_concurrency=8),
            ]
        )
        controller = WorkerManagerController(MagicMock(), scaling_policy)

        # burst runs 3 workers, 2 of them draining; warm runs 2 serving workers, above its floor of 0
        workers_by_manager = {
            WorkerManagerID(b"burst"): {b"burst-0": False, b"burst-1": True, b"burst-2": True},
            WorkerManagerID(b"warm"): {b"warm-0": False, b"warm-1": False},
        }
        worker_controller = MagicMock()
        worker_controller._worker_alive_since = {
            WorkerID(worker_id): (0.0, _create_mock_worker_heartbeat(draining=draining))
            for workers in workers_by_manager.values()
            for worker_id, draining in workers.items()
        }

        def get_workers_by_manager_id(manager_id: WorkerManagerID) -> List[WorkerID]:
            return [WorkerID(worker_id) for worker_id in workers_by_manager[manager_id]]

        worker_controller.get_workers_by_manager_id.side_effect = get_workers_by_manager_id
        task_controller = MagicMock()
        task_controller._task_id_to_task = dict[TaskID, Task]()
        binder = AsyncMock()
        controller.register(binder, task_controller, worker_controller)

        await controller.on_heartbeat(
            b"warm-src", _create_worker_manager_heartbeat(WorkerManagerID(b"warm"), max_task_concurrency=8)
        )
        binder.send.reset_mock()
        await controller.on_heartbeat(
            b"burst-src", _create_worker_manager_heartbeat(WorkerManagerID(b"burst"), max_task_concurrency=20)
        )

        (command,) = [
            call.args[1] for call in binder.send.call_args_list if isinstance(call.args[1], WorkerManagerCommand)
        ]
        (request,) = command.setDesiredTaskConcurrencyRequests
        self.assertEqual(request.taskConcurrency, 1)


def _create_mock_task(task_id: TaskID, capabilities: Optional[set[str]] = None) -> Task:
    client_id = ClientID.generate_client_id()
    return Task(
        taskId=task_id,
        source=client_id,
        metadata=b"",
        funcObjectId=ObjectID.generate_object_id(client_id),
        functionArgs=[],
        capabilities=list(capabilities or ()),
    )


def _create_mock_worker_heartbeat(queued_tasks: int = 0, draining: bool = False) -> WorkerHeartbeat:
    return WorkerHeartbeat(
        agent=Resource(cpu=1, rss=1000000),
        rssFree=500000,
        queueSize=10,
        queuedTasks=queued_tasks,
        latencyMicroseconds=100,
        taskLock=False,
        processors=[],
        capabilities=[],
        workerManagerID=WorkerManagerID(b"test"),
        state=WorkerState.draining if draining else WorkerState.active,
    )


def _create_worker_manager_heartbeat(
    worker_manager_id: WorkerManagerID, max_task_concurrency: int = 10, units: Optional[UnitCounts] = None
) -> WorkerManagerHeartbeat:
    return WorkerManagerHeartbeat(
        maxTaskConcurrency=max_task_concurrency,
        capabilities=[],
        workerManagerID=worker_manager_id,
        units=units or UnitCounts(),
    )


def _run_native_worker_manager(
    scheduler_address: str, max_task_concurrency: int = 4, worker_manager_id: str = "test_manager"
) -> None:
    from scaler.worker_manager.native.worker_manager import NativeWorkerManager

    manager = NativeWorkerManager(
        NativeWorkerManagerConfig(
            worker_manager_config=WorkerManagerConfig(
                scheduler_address=AddressConfig.from_string(scheduler_address),
                worker_manager_id=WorkerManagerID.from_string(worker_manager_id),
                object_storage_address=None,
                max_task_concurrency=max_task_concurrency,
            ),
            worker_config=WorkerConfig(
                per_worker_capabilities=CapabilitiesConfig(),
                per_worker_task_queue_size=10,
                heartbeat_interval_seconds=DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
                death_timeout_seconds=DEFAULT_WORKER_DEATH_TIMEOUT,
                garbage_collect_interval_seconds=DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
                trim_memory_threshold_bytes=DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
                hard_processor_suspend=DEFAULT_HARD_PROCESSOR_SUSPEND,
                io_threads=DEFAULT_IO_THREADS,
                event_loop="builtin",
            ),
            logging_config=LoggingConfig(paths=("/dev/stdout",), level="INFO", config_file=None),
        )
    )

    manager.run()
