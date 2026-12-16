import asyncio
import logging
import os
import pathlib
import signal
import sys
import time
from typing import Callable, Dict, Optional, assert_never

from scaler.config.common.security import SecurityConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import (
    NO_LIMIT,
    WORKER_MANAGER_PARENT_DIAL_TIMEOUT_SECONDS,
    WORKER_MANAGER_PARENT_REDIAL_INTERVAL_SECONDS,
    WORKER_MANAGER_PARENT_RELINK_SECONDS,
    WORKER_MANAGER_RESTART_BACKOFF_SECONDS,
    WORKER_MANAGER_UNIT_CONTROLLER_INTERVAL_SECONDS,
)
from scaler.config.defaults import WORKER_EXIT_NOTIFICATION_TIMEOUT_SECONDS
from scaler.config.types.address import AddressConfig
from scaler.io import ymq
from scaler.io.mixins import AsyncBinder, AsyncConnector, ConnectorRemoteType, NetworkBackend
from scaler.io.network_backends import get_network_backend_from_env
from scaler.io.utility import generate_identity_from_name
from scaler.protocol.capnp import (
    BaseMessage,
    UnitAdmit,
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
from scaler.protocol.helpers import dict_to_capabilities
from scaler.utility.event_loop import create_async_loop_routine, run_task_forever
from scaler.utility.signal_handler import install_async_shutdown_handler
from scaler.worker.agent.timeout_manager import VanillaTimeoutManager
from scaler.worker_manager.desired_concurrency import extract_desired_count
from scaler.worker_manager.mixins import UnitProvisioner
from scaler.worker_manager.unit_controller import HelloAnswer, UnitController

logger = logging.getLogger(__name__)


class WorkerManagerRunner:
    """Connects a unit controller to its parent (the scheduler, or a parent worker manager) and to its units.

    Every link is a heartbeat and an echo. The runner answers each child manager heartbeat with the task concurrency
    of one whole unit: a cloud unit is billed whole, so it runs full until it is shed.
    A unit that must drain is told so again on every heartbeat, so a lost message costs one heartbeat.
    A unit says hello on every heartbeat until it is admitted or refused, for the same reason.
    A lost parent link keeps the fleet: the runner dials the parent again until it answers.
    It drains the fleet only once the parent stays silent for `unit_timeout_seconds`.
    So a parent that restarts finds the fleet again.
    A unit (a manager with a unit id) that gets SIGTERM leaves its parent at once, then drains its fleet.
    The provisioner is created once the children address is bound, so its units dial the port the binder got.
    """

    def __init__(
        self,
        name: str,
        worker_manager_config: WorkerManagerConfig,
        heartbeat_interval_seconds: int,
        capabilities: Dict[str, int],
        create_provisioner: Callable[[AddressConfig], UnitProvisioner],
        children_address: AddressConfig,
        io_threads: int = 1,
        security_config: Optional[SecurityConfig] = None,
        parent_address: Optional[AddressConfig] = None,
        unit_id: Optional[str] = None,
        ready_file: Optional[str] = None,
    ) -> None:
        self._name = name
        self._parent_address = parent_address or worker_manager_config.scheduler_address
        self._unit_id = unit_id
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        self._capabilities = capabilities
        self._worker_manager_id = worker_manager_config.worker_manager_id
        self._create_provisioner = create_provisioner
        self._provisioner: UnitProvisioner
        self._unit_controller: UnitController
        self._children_address = children_address
        self._io_threads = io_threads
        self._security_config = security_config
        self._scale_down_cooldown_seconds = worker_manager_config.scale_down_cooldown_seconds
        self._unit_timeout_seconds = worker_manager_config.unit_timeout_seconds
        self._drain_timeout_seconds = worker_manager_config.drain_timeout_seconds
        self._ready_file = pathlib.Path(ready_file) if ready_file is not None else None
        liveness_file = worker_manager_config.liveness_file
        self._liveness_file = pathlib.Path(liveness_file) if liveness_file is not None else None
        self._parent_timeout_manager = VanillaTimeoutManager(
            death_timeout_seconds=self._unit_timeout_seconds, on_timeout=self._on_parent_timeout
        )
        self._parent_heard_at = time.monotonic()  # the last message from the parent, or the last dial that linked
        self._left_parent = False  # set on SIGTERM: the parent was told this unit is gone, and hears no more of it
        self._leave_task: Optional[asyncio.Task[None]] = None

        self._backend: Optional[NetworkBackend] = None
        self._connector_parent: Optional[AsyncConnector] = None
        self._binder_children: Optional[AsyncBinder] = None
        self._ident: bytes = b""
        self._admitted = False  # set by the parent's UnitAdmit; only a child manager waits for it
        self._task: asyncio.Task[None]

    async def _initialize_network(self) -> None:
        # A child manager is known to its parent by the unit id the parent chose.
        self._ident = self._unit_id.encode() if self._unit_id is not None else generate_identity_from_name(self._name)
        self._backend = get_network_backend_from_env(io_threads=self._io_threads)
        self._binder_children = self._backend.create_async_binder(identity=self._ident, callback=self._on_receive_child)

    def run(self) -> None:
        self._loop = asyncio.new_event_loop()
        run_task_forever(self._loop, self._run(), cleanup_callback=self.cleanup)

    async def run_in_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Run using an externally-managed loop. The caller is responsible for catching asyncio.CancelledError."""
        self._loop = loop
        await self._run()

    def cleanup(self) -> None:
        if self._connector_parent is not None:
            self._connector_parent.destroy()
        if self._binder_children is not None:
            self._binder_children.destroy()

    def _destroy(self) -> None:
        logger.info(f"Worker manager {self._ident!r} received signal, shutting down")
        self._task.cancel()

    def _register_signal(self) -> None:
        install_async_shutdown_handler(self._loop, self._destroy)
        if self._unit_id is not None and sys.platform != "win32":
            # A platform that retires a unit, such as Kubernetes deleting a pod, sends SIGTERM and waits for the exit.
            self._loop.add_signal_handler(signal.SIGTERM, self._on_sigterm)

    def _on_sigterm(self) -> None:
        if self._left_parent:
            return

        logger.info(f"{self._ident!r}: received SIGTERM, leaving the parent and draining the fleet")
        self._left_parent = True
        self._leave_task = self._loop.create_task(self._leave_parent())

    async def _leave_parent(self) -> None:
        """Tell the parent at once that this unit is gone, so that it stops counting on it, then drain the fleet."""
        await self._notify_parent_of_exit()
        await self._begin_shutdown()

    async def _run(self) -> None:
        self._task = self._loop.create_task(self._get_loops())
        await self._task

    async def _send_heartbeat(self) -> None:
        if self._connector_parent is None or self._left_parent:
            return  # no dial has started yet, or the parent was told this unit is gone
        if self._unit_id is not None and not self._admitted and not self._unit_controller.is_shutting_down():
            await self._connector_parent.send(UnitHello(), detached=True)

        status = self._unit_controller.get_status()
        max_units = self._provisioner.max_units()
        max_task_concurrency = (
            NO_LIMIT if max_units == NO_LIMIT else max_units * self._provisioner.task_concurrency_per_unit()
        )
        await self._connector_parent.send(
            WorkerManagerHeartbeat(
                maxTaskConcurrency=max_task_concurrency,
                capabilities=dict_to_capabilities(self._capabilities),
                workerManagerID=self._worker_manager_id,
                activeTaskConcurrency=status.active_task_concurrency,
                assignedTasks=status.assigned_tasks,
                units=status.units,
            ),
            detached=True,
        )

    async def _get_loops(self) -> None:
        if self._ready_file is not None:
            # Fails now if the path cannot be written, and no file left by a killed manager marks this one ready.
            self._ready_file.touch()
            self._ready_file.unlink()
        await self._touch_liveness_file()  # fails now if the path cannot be written
        await self._initialize_network()
        assert self._binder_children is not None
        await self._binder_children.bind(self._children_address, security_config=self._security_config)
        assert self._binder_children.address is not None
        self._create_unit_controller(self._binder_children.address)
        self._register_signal()

        # swallow_routine_errors=True: a manager serves many units, and a defect in one routine must not take the
        # whole fleet down with it.
        loops = [
            self._link_parent(),
            create_async_loop_routine(self._binder_children.routine, 0, swallow_routine_errors=True),
            create_async_loop_routine(self._send_heartbeat, self._heartbeat_interval_seconds),
            create_async_loop_routine(self._touch_liveness_file, self._heartbeat_interval_seconds),
            create_async_loop_routine(self._parent_timeout_manager.routine, 1),
            create_async_loop_routine(
                self._unit_controller.routine,
                WORKER_MANAGER_UNIT_CONTROLLER_INTERVAL_SECONDS,
                swallow_routine_errors=True,
            ),
            self._quit_when_shut_down(),
        ]

        try:
            await asyncio.gather(*loops)
        except asyncio.CancelledError:
            pass
        except ymq.YMQException as e:
            logger.exception(f"{self._ident!r}: failed with unhandled exception:\n{e}")
        except Exception:
            logger.exception(f"{self._ident!r}: failed with unhandled exception")

        self._remove_ready_file()  # before terminate(), which a second signal cuts short
        # Nothing is left after a drain. After a signal, whatever still runs is destroyed without one.
        await self._unit_controller.terminate()

    def _create_unit_controller(self, children_address: AddressConfig) -> None:
        self._provisioner = self._create_provisioner(children_address)
        self._unit_controller = UnitController(
            self._provisioner,
            scale_down_cooldown_seconds=self._scale_down_cooldown_seconds,
            unit_timeout_seconds=self._unit_timeout_seconds,
            drain_timeout_seconds=self._drain_timeout_seconds,
            restart_backoff_seconds=WORKER_MANAGER_RESTART_BACKOFF_SECONDS,
        )

    async def _link_parent(self) -> None:
        """Dial the parent, receive from it, and dial it again whenever the link is lost, until this unit left it."""
        while True:
            await self._dial_parent()
            if self._left_parent:
                # Again: a notification sent while a dial was failing went down with that dial's connector.
                await self._notify_parent_of_exit()
                return

            await self._send_heartbeat()  # the parent learns of this manager now, not one heartbeat interval later
            await self._receive_from_parent()
            if self._left_parent:
                return  # the parent was told this unit is gone, and says nothing more

            assert self._connector_parent is not None
            self._connector_parent.destroy()

    async def _dial_parent(self) -> None:
        """Dial until the parent answers, with a new connector for each dial, so that no dial outlives its timeout."""
        assert self._backend is not None
        while True:
            self._connector_parent = self._backend.create_async_connector(
                identity=self._ident, callback=self._on_receive_parent
            )
            try:
                async with asyncio.timeout(WORKER_MANAGER_PARENT_DIAL_TIMEOUT_SECONDS):
                    await self._connector_parent.connect(
                        self._parent_address, ConnectorRemoteType.Binder, security_config=self._security_config
                    )
                break
            except (ymq.YMQException, TimeoutError) as e:
                logger.debug(f"{self._ident!r}: the parent {self._parent_address!r} did not answer: {e!r}")
                self._connector_parent.destroy()

            await asyncio.sleep(WORKER_MANAGER_PARENT_REDIAL_INTERVAL_SECONDS)

        self._admitted = False  # a parent that restarted does not know this unit
        self._parent_heard_at = time.monotonic()
        logger.info(f"{self._ident!r}: linked to the parent {self._parent_address!r}")

    async def _receive_from_parent(self) -> None:
        """Receive from the parent until the link fails, or until it carries nothing for a while."""
        assert self._connector_parent is not None
        while True:
            try:
                async with asyncio.timeout(
                    self._parent_heard_at + WORKER_MANAGER_PARENT_RELINK_SECONDS - time.monotonic()
                ):
                    message = await self._connector_parent.receive()
            except TimeoutError:
                if not self._left_parent:
                    logger.warning(
                        f"{self._ident!r}: nothing from the parent for {WORKER_MANAGER_PARENT_RELINK_SECONDS}s, "
                        "dialing it again"
                    )
                return
            except ymq.YMQException as e:
                if not self._left_parent:
                    logger.warning(f"{self._ident!r}: lost the link to the parent ({e.code.name}), dialing it again")
                return

            self._parent_heard_at = time.monotonic()
            self._parent_timeout_manager.update_last_seen_time()
            if message is not None:
                await self._on_receive_parent(message)

    def _on_parent_timeout(self) -> None:
        if self._left_parent:
            return  # the parent was told this unit is gone, and says nothing more

        logger.warning(
            f"{self._ident!r}: nothing from the parent for {self._unit_timeout_seconds}s, draining the fleet"
        )
        self._unit_controller.begin_shutdown()

    async def _begin_shutdown(self) -> None:
        """Drain the fleet, telling each reachable unit at once rather than on its next heartbeat."""
        assert self._binder_children is not None
        self._unit_controller.begin_shutdown()
        await self._unit_controller.routine()

        for unit_id in self._unit_controller.get_connected_unit_ids():
            if self._unit_controller.is_unit_serving(unit_id):
                continue

            await self._binder_children.send(unit_id.encode(), UnitShutdown(), detached=True)

    async def _quit_when_shut_down(self) -> None:
        await self._unit_controller.wait_until_shut_down()

        logger.info(f"{self._ident!r}: the fleet is gone, quitting")
        # Before the notification: the parent may tear the resource down as soon as it arrives.
        self._remove_ready_file()
        if not self._left_parent:
            await self._notify_parent_of_exit()
        self._task.cancel()

    async def _notify_parent_of_exit(self) -> None:
        """Send the notification, but never let a parent that is gone block the exit."""
        if self._connector_parent is None:
            return  # never dialed

        try:
            async with asyncio.timeout(WORKER_EXIT_NOTIFICATION_TIMEOUT_SECONDS):
                await self._connector_parent.send(WorkerManagerDisconnectNotification(), detached=False)
        except (ymq.YMQException, TimeoutError) as e:
            logger.warning(f"{self._ident!r}: could not notify the parent of exit, quitting anyway: {e!r}")

    async def _on_receive_parent(self, message: BaseMessage) -> None:
        try:
            if isinstance(message, WorkerManagerCommand):
                await self._handle_command(message)
            elif isinstance(message, WorkerManagerHeartbeatEcho):
                pass  # _receive_from_parent records every message from the parent
            elif isinstance(message, UnitAdmit):
                self._admitted = True
            elif isinstance(message, UnitShutdown):
                await self._begin_shutdown()
            else:
                logger.warning(f"Unknown action: received unrecognized message type {type(message).__name__!r}")
        except Exception:
            logger.exception(f"Unhandled exception while processing message {type(message).__name__}")

    async def _handle_command(self, command: WorkerManagerCommand) -> None:
        requests = getattr(command, "setDesiredTaskConcurrencyRequests", None)
        if requests is None:
            logger.warning("Unknown action: received WorkerManagerCommand with no recognized payload")
            return
        self._unit_controller.set_desired_task_concurrency(extract_desired_count(list(requests), self._capabilities))
        self._write_ready_file()

    async def _touch_liveness_file(self) -> None:
        """Show a liveness probe that the event loop runs: only a loop that runs touches the file."""
        if self._liveness_file is not None:
            self._liveness_file.touch()

    def _write_ready_file(self) -> None:
        """Mark this manager in service once its parent commands it. A manager that is shutting down never is."""
        if self._ready_file is None or self._ready_file.exists() or self._unit_controller.is_shutting_down():
            return

        # Write then rename, so a probe never reads a partial pid.
        partial_file = self._ready_file.with_name(self._ready_file.name + ".partial")
        partial_file.write_text(f"{os.getpid()}\n")
        os.replace(partial_file, self._ready_file)
        logger.info(f"{self._ident!r}: wrote ready file {str(self._ready_file)!r}")

    def _remove_ready_file(self) -> None:
        if self._ready_file is None or not self._ready_file.exists():
            return

        self._ready_file.unlink(missing_ok=True)
        logger.info(f"{self._ident!r}: removed ready file {str(self._ready_file)!r}")

    async def _on_receive_child(self, source: bytes, message: BaseMessage) -> None:
        unit_id = source.decode()  # each unit dials with the unit id it was created with as its identity

        if isinstance(message, UnitHello):
            assert self._binder_children is not None
            answer = self._unit_controller.on_unit_hello(unit_id)
            match answer:
                case HelloAnswer.admit:
                    await self._binder_children.send(source, UnitAdmit(), detached=True)
                case HelloAnswer.refuse:
                    await self._binder_children.send(source, UnitShutdown(), detached=True)
                case HelloAnswer.ask_again:
                    pass  # the unit says hello again
                case _:
                    assert_never(answer)
            return

        if isinstance(message, WorkerHeartbeat):
            assert self._binder_children is not None
            busy_processors = sum(processor.hasTask for processor in message.processors)
            self._unit_controller.on_unit_heartbeat(
                unit_id, self._provisioner.task_concurrency_per_unit(), message.queuedTasks + busy_processors
            )
            await self._binder_children.send(source, WorkerHeartbeatEcho(), detached=True)
            if not self._unit_controller.is_unit_serving(unit_id):
                await self._binder_children.send(source, UnitShutdown(), detached=True)
            return

        if isinstance(message, WorkerManagerHeartbeat):
            assert self._binder_children is not None
            self._unit_controller.on_unit_heartbeat(unit_id, message.activeTaskConcurrency, message.assignedTasks)
            await self._binder_children.send(source, WorkerManagerHeartbeatEcho(), detached=True)
            instruction = self._instruction_for(unit_id)
            if instruction is not None:
                await self._binder_children.send(source, instruction, detached=True)
            return

        if isinstance(message, (WorkerDisconnectNotification, WorkerManagerDisconnectNotification)):
            self._unit_controller.on_unit_disconnect(unit_id)
            await self._unit_controller.routine()  # reap the unit now, not on the next routine
            return

        logger.error(f"unknown message from unit {unit_id!r}: {message}")

    def _instruction_for(self, unit_id: str) -> Optional[BaseMessage]:
        """What a child manager runs: nothing until it is admitted, so it starts no worker."""
        if not self._unit_controller.is_unit_serving(unit_id):
            return UnitShutdown()
        if not self._unit_controller.is_unit_active(unit_id):
            return None

        return WorkerManagerCommand(
            setDesiredTaskConcurrencyRequests=[
                WorkerManagerCommand.DesiredTaskConcurrencyRequest(
                    taskConcurrency=self._provisioner.task_concurrency_per_unit(), capabilities=[]
                )
            ]
        )
