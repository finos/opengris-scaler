import asyncio
import logging
import os
import pathlib
import tempfile
import time
import unittest
from typing import List, Optional
from unittest.mock import AsyncMock, MagicMock, patch

from typing_extensions import override

from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import NO_LIMIT
from scaler.config.types.address import AddressConfig
from scaler.config.types.capability import CapabilitiesConfig
from scaler.io import ymq
from scaler.io.mixins import AsyncConnector
from scaler.io.utility import deserialize, serialize
from scaler.protocol.capnp import (
    BaseMessage,
    ObjectInstruction,
    ObjectMetadata,
    Task,
    TaskCancel,
    UnitAdmit,
    UnitCounts,
    UnitDraining,
    UnitHello,
    UnitShutdown,
    WorkerDisconnectNotification,
    WorkerHeartbeat,
    WorkerHeartbeatEcho,
    WorkerManagerCommand,
    WorkerManagerDisconnectNotification,
    WorkerManagerHeartbeat,
    WorkerManagerHeartbeatEcho,
)
from scaler.utility.identifiers import ClientID, ObjectID, TaskID, WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.utility.metadata.task_flags import TaskFlags
from scaler.utility.otel import empty_trace_context
from scaler.worker_manager import runner
from scaler.worker_manager.mixins import UnitLiveness, UnitProvisioner
from scaler.worker_manager.proxy.worker_process import WorkerProcess
from scaler.worker_manager.runner import WorkerManagerRunner
from scaler.worker_manager.unit_controller import ProvisionerUnitController, Unit, UnitState
from tests.utility.utility import logging_test_name

TASK_CONCURRENCY_PER_UNIT = 4
UNIT_TIMEOUT_SECONDS = 30
LINK_TIMEOUT_SECONDS = 10
RECEIVE_SECONDS = 0.01
UNITS_STOP_SECONDS = 0.1

# Longer than one loop step: an exit that ends every task can cut such a send short.
SLOW_SEND_SECONDS = 0.05


class TestChildManagerTaskConcurrency(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        provisioner = MagicMock(spec=UnitProvisioner)

        def create_unit(unit_id: str) -> str:
            return unit_id

        provisioner.create_unit = AsyncMock(side_effect=create_unit)
        provisioner.max_units.return_value = -1
        provisioner.task_concurrency_per_unit.return_value = TASK_CONCURRENCY_PER_UNIT
        provisioner.startup_timeout_seconds.return_value = 60
        provisioner.check_unit_liveness.return_value = UnitLiveness.alive
        worker_manager_config = WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"),
            worker_manager_id=WorkerManagerID(b"mgr"),
            scale_down_cooldown_seconds=60,
        )
        self.controller = ProvisionerUnitController(provisioner, CapabilitiesConfig(), worker_manager_config)
        self.runner = WorkerManagerRunner(
            name="test_runner",
            worker_manager_config=worker_manager_config,
            heartbeat_interval_seconds=5,
            create_unit_controller=lambda _children_address: self.controller,
            children_address=AddressConfig.from_string("tcp://127.0.0.1:2"),
            otel_relay=True,
        )
        # _get_loops creates the controller after the bind, which never runs here
        self.runner._unit_controller = self.controller
        self.binder = AsyncMock()
        self.runner._binder_children = self.binder

    async def __child_heartbeat(self, unit_id: str, assigned_tasks: int) -> int:
        """Send a child manager heartbeat from `unit_id`, and return the task concurrency the runner asks of it."""
        heartbeat = WorkerManagerHeartbeat(
            maxTaskConcurrency=TASK_CONCURRENCY_PER_UNIT,
            capabilities=[],
            workerManagerID=WorkerManagerID(unit_id.encode()),
            activeTaskConcurrency=TASK_CONCURRENCY_PER_UNIT,
            assignedTasks=assigned_tasks,
            units=UnitCounts(),
        )
        self.binder.send.reset_mock()
        message = deserialize(serialize(heartbeat))
        assert message is not None
        await self.runner._on_receive_child(unit_id.encode(), message)
        (command,) = [
            call.args[1] for call in self.binder.send.call_args_list if isinstance(call.args[1], WorkerManagerCommand)
        ]
        return command.setDesiredTaskConcurrencyRequests[0].taskConcurrency

    async def test_every_child_manager_runs_a_whole_unit_while_the_fleet_shrinks(self) -> None:
        """A unit the shed keeps never drains first: every child is asked for the task concurrency of a whole unit."""
        controller = self.controller
        controller.set_desired_task_concurrency(3 * TASK_CONCURRENCY_PER_UNIT)
        await controller.routine()
        for _ in range(3):  # let each create return
            await asyncio.sleep(0)
        first, second, busiest = list(controller._units)
        for unit_id in (first, second, busiest):
            controller.on_unit_hello(unit_id)
        for unit_id in (first, second):
            await self.__child_heartbeat(unit_id, assigned_tasks=0)
        await self.__child_heartbeat(busiest, assigned_tasks=TASK_CONCURRENCY_PER_UNIT)

        controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT // 2)
        await controller.routine()

        for unit_id in (first, second, busiest):
            self.assertEqual(await self.__child_heartbeat(unit_id, assigned_tasks=0), TASK_CONCURRENCY_PER_UNIT)


class TestUnitMessages(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.provisioner = MagicMock(spec=UnitProvisioner)

        def create_unit(unit_id: str) -> str:
            return unit_id

        self.provisioner.create_unit = AsyncMock(side_effect=create_unit)
        self.provisioner.max_units.return_value = NO_LIMIT
        self.provisioner.task_concurrency_per_unit.return_value = TASK_CONCURRENCY_PER_UNIT
        self.provisioner.startup_timeout_seconds.return_value = 60
        self.provisioner.check_unit_liveness.return_value = UnitLiveness.alive
        worker_manager_config = WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"), worker_manager_id=WorkerManagerID(b"mgr")
        )
        self.controller = ProvisionerUnitController(self.provisioner, CapabilitiesConfig(), worker_manager_config)
        self.runner = WorkerManagerRunner(
            name="test_runner",
            worker_manager_config=worker_manager_config,
            heartbeat_interval_seconds=5,
            create_unit_controller=lambda _children_address: self.controller,
            children_address=AddressConfig.from_string("tcp://127.0.0.1:2"),
            parent_address=AddressConfig.from_string("tcp://127.0.0.1:3"),
            unit_id="child-unit",
            otel_relay=False,
        )
        # _get_loops creates the controller after the bind, which never runs here
        self.runner._unit_controller = self.controller
        self.binder = AsyncMock()
        self.runner._binder_children = self.binder
        self.parent = AsyncMock()
        self.runner._connector_parent = self.parent

    async def __created_unit(self) -> str:
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.controller.routine()
        for _ in range(3):  # let the create return
            await asyncio.sleep(0)
        (unit_id,) = self.controller._units
        return unit_id

    async def __answers_to(self, unit_id: str, message: object) -> List[type]:
        self.binder.send.reset_mock()
        await self.runner._on_receive_child(unit_id.encode(), message)  # type: ignore[arg-type]
        return [type(call.args[1]) for call in self.binder.send.call_args_list]

    async def test_a_created_unit_is_admitted_at_its_hello(self) -> None:
        unit_id = await self.__created_unit()
        self.assertEqual(await self.__answers_to(unit_id, UnitHello()), [UnitAdmit])
        self.assertTrue(self.controller.is_unit_active(unit_id))

    async def test_a_hello_during_the_create_gets_no_answer(self) -> None:
        """The unit says hello again on its next heartbeat interval."""
        create_returns = asyncio.Event()

        async def create_unit(unit_id: str) -> str:
            await create_returns.wait()
            return unit_id

        self.provisioner.create_unit = AsyncMock(side_effect=create_unit)
        self.controller.set_desired_task_concurrency(TASK_CONCURRENCY_PER_UNIT)
        await self.controller.routine()
        (unit_id,) = self.controller._units

        self.assertEqual(await self.__answers_to(unit_id, UnitHello()), [])

        create_returns.set()
        for _ in range(3):
            await asyncio.sleep(0)
        self.assertEqual(await self.__answers_to(unit_id, UnitHello()), [UnitAdmit])

    async def test_a_unit_shed_before_its_admission_is_refused_at_its_hello(self) -> None:
        unit_id = await self.__created_unit()
        self.controller.begin_shutdown()
        await self.controller.routine()

        self.assertEqual(await self.__answers_to(unit_id, UnitHello()), [UnitShutdown])

    async def test_an_unknown_unit_is_refused_at_its_hello(self) -> None:
        self.assertEqual(await self.__answers_to("unknown", UnitHello()), [UnitShutdown])

    async def test_a_child_manager_gets_no_command_before_its_admission(self) -> None:
        """A child manager starts no worker, so it holds no task, until it is admitted."""
        unit_id = await self.__created_unit()
        heartbeat = deserialize(
            serialize(
                WorkerManagerHeartbeat(
                    maxTaskConcurrency=TASK_CONCURRENCY_PER_UNIT,
                    capabilities=[],
                    workerManagerID=WorkerManagerID(unit_id.encode()),
                    activeTaskConcurrency=0,
                    assignedTasks=0,
                    units=UnitCounts(),
                )
            )
        )
        self.assertEqual(await self.__answers_to(unit_id, heartbeat), [WorkerManagerHeartbeatEcho])

        await self.__answers_to(unit_id, UnitHello())
        self.assertEqual(
            await self.__answers_to(unit_id, heartbeat), [WorkerManagerHeartbeatEcho, WorkerManagerCommand]
        )

    async def test_a_child_manager_says_hello_with_each_heartbeat_until_admitted(self) -> None:
        await self.runner._send_heartbeat()
        sent = [type(call.args[0]) for call in self.parent.send.call_args_list]
        self.assertEqual(sent, [UnitHello, WorkerManagerHeartbeat])

        await self.runner._on_receive_parent(UnitAdmit())
        self.parent.send.reset_mock()
        await self.runner._send_heartbeat()
        self.assertEqual([type(call.args[0]) for call in self.parent.send.call_args_list], [WorkerManagerHeartbeat])

    async def test_a_child_manager_on_sigterm_drains_and_says_so_at_once_and_with_every_heartbeat(self) -> None:
        """The parent replaces the unit at once, and a lost UnitDraining costs one heartbeat."""
        self.runner._loop = asyncio.get_running_loop()
        self.runner._on_sigterm()
        assert self.runner._sigterm_drain_task is not None
        await self.runner._sigterm_drain_task
        self.assertEqual([type(call.args[0]) for call in self.parent.send.call_args_list], [UnitDraining])
        self.assertTrue(self.controller.is_shutting_down())

        self.parent.send.reset_mock()
        await self.runner._send_heartbeat()
        sent = [type(call.args[0]) for call in self.parent.send.call_args_list]
        self.assertEqual(sent, [UnitDraining, WorkerManagerHeartbeat])

    async def test_a_child_manager_on_sigterm_as_its_fleet_ends_notifies_its_parent_before_it_exits(self) -> None:
        """The exit ends every other task, so the notification must be sent by the exit itself."""
        sent: List[type] = []

        async def slow_send(message: BaseMessage, detached: bool) -> None:
            await asyncio.sleep(SLOW_SEND_SECONDS)
            sent.append(type(message))

        self.parent.send = AsyncMock(side_effect=slow_send)
        self.runner._loop = asyncio.get_running_loop()
        self.runner._task = MagicMock()  # the main task: the exit cancels it, then every other task
        quit_loop = asyncio.ensure_future(self.runner._quit_when_shut_down())
        await asyncio.sleep(0)

        # In one loop step: a UnitShutdown ends a fleet of no units, and SIGTERM arrives.
        self.controller.begin_shutdown()
        self.runner._on_sigterm()
        await quit_loop
        self.runner._task.cancel.assert_called_once()
        self.assertIn(WorkerManagerDisconnectNotification, sent)

    async def test_a_unit_that_drains_on_its_own_no_longer_serves(self) -> None:
        unit_id = await self.__created_unit()
        await self.__answers_to(unit_id, UnitHello())

        self.assertEqual(await self.__answers_to(unit_id, UnitDraining()), [])
        self.assertFalse(self.controller.is_unit_serving(unit_id))


class TestWorkerManagerHandleCommand(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.provisioner = MagicMock(spec=UnitProvisioner)
        self.provisioner.max_units.return_value = 4
        self.provisioner.task_concurrency_per_unit.return_value = 1
        self.provisioner.check_unit_liveness.return_value = UnitLiveness.alive
        self.send_mock = AsyncMock()
        worker_manager_config = WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"), worker_manager_id=WorkerManagerID(b"mgr")
        )
        self.controller = ProvisionerUnitController(
            self.provisioner, CapabilitiesConfig.from_set({"linux", "cpu"}), worker_manager_config
        )
        self.runner = WorkerManagerRunner(
            name="test_runner",
            worker_manager_config=worker_manager_config,
            heartbeat_interval_seconds=5,
            create_unit_controller=lambda _children_address: self.controller,
            children_address=AddressConfig.from_string("tcp://127.0.0.1:2"),
            otel_relay=True,
        )
        connector = AsyncMock()
        connector.send = self.send_mock
        self.runner._connector_parent = connector
        # _get_loops creates the controller after the bind, which never runs here
        self.runner._unit_controller = self.controller

    async def test_heartbeat_advertises_sorted_capabilities(self) -> None:
        await self.runner._send_heartbeat()
        heartbeat = self.send_mock.call_args.args[0]
        self.assertEqual(list(WorkerManagerHeartbeat.from_bytes(heartbeat.to_bytes()).capabilities), ["cpu", "linux"])

    async def test_a_manager_without_a_limit_advertises_no_limit_on_the_wire(self) -> None:
        """NO_LIMIT is not multiplied by the task concurrency per unit, and survives serialization."""
        self.provisioner.max_units.return_value = NO_LIMIT
        self.provisioner.task_concurrency_per_unit.return_value = 4

        await self.runner._send_heartbeat()

        ((heartbeat,),) = [call.args for call in self.send_mock.call_args_list]
        self.assertEqual(WorkerManagerHeartbeat.from_bytes(heartbeat.to_bytes()).maxTaskConcurrency, NO_LIMIT)

    async def test_a_manager_with_a_limit_advertises_its_task_concurrency(self) -> None:
        self.provisioner.max_units.return_value = 3
        self.provisioner.task_concurrency_per_unit.return_value = 4

        await self.runner._send_heartbeat()

        ((heartbeat,),) = [call.args for call in self.send_mock.call_args_list]
        self.assertEqual(WorkerManagerHeartbeat.from_bytes(heartbeat.to_bytes()).maxTaskConcurrency, 12)

    async def test_command_sets_the_matching_desired_task_concurrency(self) -> None:
        cmd = WorkerManagerCommand(
            setDesiredTaskConcurrencyRequests=[
                WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=3, capabilities=[]),
                WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=5, capabilities=["gpu"]),
            ],
            traceContext=empty_trace_context(),
        )

        await self.runner._handle_command(cmd)

        self.assertEqual(self.controller._desired_task_concurrency, 3)
        self.send_mock.assert_not_called()

    async def test_unknown_command_payload_logs_warning_without_crashing(self) -> None:
        cmd = MagicMock(spec=WorkerManagerCommand)
        # Remove the only recognized payload field to simulate an unknown variant from a
        # newer scheduler (or a remote worker manager) that this runner does not understand.
        del cmd.setDesiredTaskConcurrencyRequests

        with self.assertLogs("scaler", level=logging.WARNING) as captured:
            await self.runner._handle_command(cmd)

        self.assertTrue(any("Unknown action" in m for m in captured.output))
        self.assertEqual(self.controller._desired_task_concurrency, 0)
        self.send_mock.assert_not_called()

    async def test_unknown_message_type_logs_warning_without_crashing(self) -> None:
        class _Unknown:
            pass

        with self.assertLogs("scaler", level=logging.WARNING) as captured:
            await self.runner._on_receive_parent(_Unknown())  # type: ignore[arg-type]

        self.assertTrue(any("Unknown action" in m or "unrecognized" in m for m in captured.output))
        self.send_mock.assert_not_called()

    async def test_a_disconnect_notification_from_a_unit_reaches_the_controller(self) -> None:
        """A worker and a child manager report their exit with their own notification; both end the unit."""
        for notification in (WorkerDisconnectNotification(), WorkerManagerDisconnectNotification()):
            with self.subTest(notification=type(notification).__name__):
                self.runner._unit_controller.on_unit_disconnect = MagicMock()  # type: ignore[method-assign]

                await self.runner._on_receive_child(b"unit-1", notification)

                self.runner._unit_controller.on_unit_disconnect.assert_called_once_with("unit-1")

    async def test_a_worker_heartbeat_gets_an_echo(self) -> None:
        binder = AsyncMock()
        self.runner._binder_children = binder

        heartbeat = deserialize(serialize(WorkerHeartbeat()))  # a field read needs a struct off the wire
        assert heartbeat is not None
        await self.runner._on_receive_child(b"unit-1", heartbeat)

        echo_call = binder.send.call_args_list[0]
        self.assertEqual(echo_call.args[0], b"unit-1")
        self.assertIsInstance(echo_call.args[1], WorkerHeartbeatEcho)

    async def test_a_shutdown_tells_each_connected_unit_at_once(self) -> None:
        """A UnitShutdown from the parent reaches every unit that sent a heartbeat, before its next one."""
        unit_ids = ["unit-a", "unit-b"]
        for unit_id in unit_ids:
            self.controller._units[unit_id] = Unit(
                unit_id=unit_id, handle=unit_id, state=UnitState.active, state_since=time.monotonic()
            )
            self.runner._unit_controller.on_unit_heartbeat(unit_id, active_task_concurrency=1, assigned_tasks=0)
        binder = AsyncMock()
        self.runner._binder_children = binder

        await self.runner._on_receive_parent(UnitShutdown())

        sent = {call.args[0]: call.args[1] for call in binder.send.call_args_list}
        self.assertEqual(set(sent), {unit_id.encode() for unit_id in unit_ids})
        for message in sent.values():
            self.assertIsInstance(message, UnitShutdown)


class TestParentLink(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        provisioner = MagicMock(spec=UnitProvisioner)
        provisioner.max_units.return_value = NO_LIMIT
        worker_manager_config = WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"),
            worker_manager_id=WorkerManagerID(b"mgr"),
            unit_timeout_seconds=UNIT_TIMEOUT_SECONDS,
        )
        self.controller = ProvisionerUnitController(provisioner, CapabilitiesConfig(), worker_manager_config)
        self.runner = WorkerManagerRunner(
            name="test_runner",
            worker_manager_config=worker_manager_config,
            heartbeat_interval_seconds=5,
            create_unit_controller=lambda _children_address: self.controller,
            children_address=AddressConfig.from_string("tcp://127.0.0.1:2"),
            parent_address=AddressConfig.from_string("tcp://127.0.0.1:3"),
            unit_id="child-unit",
            otel_relay=False,
        )
        # _get_loops creates the controller after the bind, which never runs here
        self.runner._unit_controller = self.controller

    async def test_a_lost_link_is_dialed_again_until_the_parent_answers(self) -> None:
        """The fleet stays meanwhile, and the unit says hello to the parent that answers."""
        closed = ymq.ConnectorSocketClosedByRemoteEndError(ymq.ErrorCode.ConnectorSocketClosedByRemoteEnd, "")
        lost, refused, linked = (MagicMock(spec=AsyncConnector) for _ in range(3))
        lost.routine.side_effect = closed
        refused.connect.side_effect = closed
        receiving = asyncio.Event()

        async def receive() -> None:
            receiving.set()
            await asyncio.Event().wait()

        linked.routine.side_effect = receive
        self.runner._backend = MagicMock()
        self.runner._backend.create_async_connector.side_effect = [lost, refused, linked]
        self.enterContext(patch.object(runner, "WORKER_MANAGER_PARENT_REDIAL_INTERVAL_SECONDS", 0))

        await self.runner._dial_parent()
        await self.runner._on_receive_parent(UnitAdmit())
        link = asyncio.ensure_future(self.runner._receive_from_parent())
        await asyncio.wait_for(receiving.wait(), LINK_TIMEOUT_SECONDS)
        await self.runner._send_heartbeat()
        link.cancel()

        lost.destroy.assert_called_once()
        refused.routine.assert_not_called()
        self.assertEqual(
            [type(call.args[0]) for call in linked.send.call_args_list], [UnitHello, WorkerManagerHeartbeat]
        )
        self.assertFalse(self.controller.is_shutting_down())

    async def test_the_fleet_drains_once_the_parent_is_silent_for_the_unit_timeout(self) -> None:
        self.runner._parent_timeout_manager._last_seen_time -= UNIT_TIMEOUT_SECONDS - 1
        await self.runner._parent_timeout_manager.routine()
        self.assertFalse(self.controller.is_shutting_down())

        self.runner._parent_timeout_manager._last_seen_time -= 2
        await self.runner._parent_timeout_manager.routine()
        self.assertTrue(self.controller.is_shutting_down())


class _LostParentConnector:
    """A parent connector whose scheduler goes away right after the loops start."""

    send = AsyncMock()
    connect = AsyncMock()

    async def routine(self) -> None:
        await asyncio.sleep(RECEIVE_SECONDS)
        raise ConnectionError("the scheduler went away")


class _ReceiveCountingBinder:
    """A children binder that counts the loops receiving on it at once."""

    address = AddressConfig.from_string("tcp://127.0.0.1:2")
    bind = AsyncMock()
    send = AsyncMock()

    def __init__(self) -> None:
        self.receivers = 0
        self.most_receivers = 0
        self.receive_calls = 0

    async def routine(self) -> None:
        self.receivers += 1
        self.receive_calls += 1
        self.most_receivers = max(self.most_receivers, self.receivers)
        try:
            await asyncio.sleep(RECEIVE_SECONDS)
        finally:
            self.receivers -= 1


class TestWorkerManagerShutdown(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        provisioner = MagicMock(spec=UnitProvisioner)
        provisioner.max_units.return_value = 4
        provisioner.task_concurrency_per_unit.return_value = 1
        worker_manager_config = WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"), worker_manager_id=WorkerManagerID(b"mgr")
        )
        self.runner = WorkerManagerRunner(
            name="test_runner",
            worker_manager_config=worker_manager_config,
            heartbeat_interval_seconds=5,
            create_unit_controller=lambda _children_address: ProvisionerUnitController(
                provisioner, CapabilitiesConfig(), worker_manager_config
            ),
            children_address=AddressConfig.from_string("tcp://127.0.0.1:2"),
            otel_relay=True,
        )

        self.binder = _ReceiveCountingBinder()

        async def initialize_network() -> None:
            self.runner._backend = MagicMock()
            self.runner._backend.create_async_connector.return_value = _LostParentConnector()
            self.runner._binder_children = self.binder  # type: ignore[assignment]

        self.runner._initialize_network = initialize_network  # type: ignore[method-assign]
        self.runner._register_sigterm_drain = MagicMock()  # type: ignore[method-assign]
        signal_handler_patch = patch("scaler.worker_manager.runner.install_async_shutdown_handler")
        signal_handler_patch.start()
        self.addCleanup(signal_handler_patch.stop)

    async def test_a_lost_scheduler_leaves_one_receiver_while_units_stop_and_none_after(self) -> None:
        async def terminate() -> None:
            await asyncio.sleep(UNITS_STOP_SECONDS)

        create_unit_controller = self.runner._create_unit_controller

        def create_unit_controller_stopping_slowly(children_address: AddressConfig) -> None:
            create_unit_controller(children_address)
            self.runner._unit_controller.terminate = terminate  # type: ignore[method-assign]

        self.runner._create_unit_controller = create_unit_controller_stopping_slowly  # type: ignore[method-assign]
        self.runner._loop = asyncio.get_running_loop()

        await self.runner._get_loops()
        receive_calls_at_return = self.binder.receive_calls
        await asyncio.sleep(UNITS_STOP_SECONDS)

        self.assertEqual(self.binder.most_receivers, 1)
        self.assertEqual(self.binder.receive_calls, receive_calls_at_return)


class TestWorkerManagerReadyFile(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.directory = tempfile.TemporaryDirectory()
        self.ready_file = os.path.join(self.directory.name, "ready")
        worker_manager_config = WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"), worker_manager_id=WorkerManagerID(b"mgr")
        )
        controller = ProvisionerUnitController(
            MagicMock(spec=UnitProvisioner), CapabilitiesConfig(), worker_manager_config
        )
        self.runner = WorkerManagerRunner(
            name="test_runner",
            worker_manager_config=worker_manager_config,
            heartbeat_interval_seconds=5,
            create_unit_controller=lambda _children_address: controller,
            children_address=AddressConfig.from_string("tcp://127.0.0.1:2"),
            otel_relay=False,
            ready_file=self.ready_file,
        )
        # _get_loops creates the controller after the bind, which never runs here
        self.runner._unit_controller = controller

    @override
    def tearDown(self) -> None:
        self.directory.cleanup()

    async def __command(self, task_concurrency: int) -> None:
        request = WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=task_concurrency, capabilities=[])
        command = WorkerManagerCommand(setDesiredTaskConcurrencyRequests=[request], traceContext=empty_trace_context())
        await self.runner._handle_command(command)

    async def test_the_first_command_writes_the_pid_even_for_a_target_of_zero(self) -> None:
        """An idle manager is in service: only a retired one may read as not ready."""
        self.assertFalse(os.path.exists(self.ready_file))
        await self.__command(0)
        with open(self.ready_file) as ready:
            self.assertEqual(ready.read().strip(), str(os.getpid()))

    async def test_a_command_after_shutdown_began_writes_no_ready_file(self) -> None:
        self.runner._unit_controller.begin_shutdown()
        await self.__command(2)
        self.assertFalse(os.path.exists(self.ready_file))

    async def test_a_ready_file_that_cannot_be_written_fails_the_start(self) -> None:
        """Not the first command, whose handler only logs: the manager would run, and its probe would never pass."""
        self.runner._ready_file = pathlib.Path(self.directory.name, "missing", "ready")
        with self.assertRaises(FileNotFoundError):
            await self.runner._get_loops()

    async def test_the_start_never_creates_the_ready_file(self) -> None:
        """Not even for a moment: a probe that only checks for the file would take this manager for one in service."""
        with (
            patch("pathlib.Path.unlink"),  # a file that the start creates and removes again stays behind
            patch.object(self.runner, "_initialize_network", side_effect=InterruptedError),
            self.assertRaises(InterruptedError),
        ):
            await self.runner._get_loops()
        self.assertFalse(os.path.exists(self.ready_file))


class TestWorkerProcessOnReceiveExternal(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)
        self.on_heartbeat_echo = AsyncMock()
        self.on_task_new = AsyncMock()
        self.on_cancel_task = AsyncMock()
        self.on_object_instruction = AsyncMock()
        self.task_cancel = MagicMock()

        heartbeat_manager = MagicMock()
        heartbeat_manager.on_heartbeat_echo = self.on_heartbeat_echo
        task_manager = MagicMock()
        task_manager.on_task_new = self.on_task_new
        task_manager.on_cancel_task = self.on_cancel_task
        task_manager.on_object_instruction = self.on_object_instruction

        self.wp = WorkerProcess(
            name="test_worker",
            address=MagicMock(),
            object_storage_address=None,
            capabilities=CapabilitiesConfig(),
            base_concurrency=1,
            heartbeat_interval_seconds=1,
            death_timeout_seconds=10,
            task_queue_size=10,
            io_threads=1,
            event_loop="asyncio",
            worker_manager_id=WorkerManagerID(b"mgr"),
            worker_manager_address=MagicMock(),
            unit_id="unit",
            otel_relay=False,
            otel_endpoint=None,
            processor_status_provider_factory=MagicMock(),
            execution_backend_factory=MagicMock(),
        )
        self.wp._heartbeat_manager = heartbeat_manager
        self.wp._task_manager = task_manager
        self.wp._task = self.task_cancel

    async def _dispatch(self, message: object) -> None:
        await self.wp._WorkerProcess__on_receive_external(message)  # pyrefly: ignore[missing-attribute]

    async def test_messages_before_heartbeat_echo_are_queued(self) -> None:
        task = _make_task()
        await self._dispatch(task)

        self.assertEqual(len(self.wp._backoff_message_queue), 1)
        self.assertIs(self.wp._backoff_message_queue[0], task)
        self.on_task_new.assert_not_called()

    async def test_queued_messages_replayed_in_order_after_heartbeat_echo(self) -> None:
        task1 = _make_task()
        task2 = _make_task()
        await self._dispatch(task1)
        await self._dispatch(task2)
        self.assertEqual(len(self.wp._backoff_message_queue), 2)

        echo = WorkerHeartbeatEcho()
        await self._dispatch(echo)

        self.assertTrue(self.wp._heartbeat_received)
        self.assertEqual(len(self.wp._backoff_message_queue), 0)
        self.on_heartbeat_echo.assert_called_once_with(echo)
        calls = self.on_task_new.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertIs(calls[0][0][0], task1)
        self.assertIs(calls[1][0][0], task2)

    async def test_task_routes_to_on_task_new(self) -> None:
        self.wp._heartbeat_received = True
        task = _make_task()
        await self._dispatch(task)
        self.on_task_new.assert_called_once_with(task)

    async def test_task_cancel_routes_to_on_cancel_task(self) -> None:
        self.wp._heartbeat_received = True
        cancel = _make_task_cancel()
        await self._dispatch(cancel)
        self.on_cancel_task.assert_called_once_with(cancel)

    async def test_object_instruction_routes_to_on_object_instruction(self) -> None:
        self.wp._heartbeat_received = True
        instruction = _make_object_instruction()
        await self._dispatch(instruction)
        self.on_object_instruction.assert_called_once_with(instruction)

    async def test_unknown_message_type_raises_type_error(self) -> None:
        self.wp._heartbeat_received = True

        class _Unknown:
            pass

        with self.assertRaises(TypeError):
            await self._dispatch(_Unknown())


def _make_task(source: Optional[ClientID] = None) -> Task:
    source = source or ClientID.generate_client_id()
    return Task(
        taskId=TaskID.generate_task_id(),
        source=source,
        metadata=TaskFlags(priority=0).serialize(),
        funcObjectId=ObjectID.generate_object_id(source),
        functionArgs=[],
        capabilities=[],
    )


def _make_task_cancel() -> TaskCancel:
    return TaskCancel(taskId=TaskID.generate_task_id(), flags=TaskCancel.TaskCancelFlags(force=False))


def _make_object_instruction() -> ObjectInstruction:
    client_id = ClientID.generate_client_id()
    return ObjectInstruction(
        instructionType=ObjectInstruction.ObjectInstructionType.delete,
        objectUser=client_id,
        objectMetadata=ObjectMetadata(
            objectIds=(ObjectID.generate_object_id(client_id),), objectTypes=(), objectNames=()
        ),
    )
