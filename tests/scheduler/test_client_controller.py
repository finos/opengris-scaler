import asyncio
import time
import unittest
from typing import Any, Coroutine, List, Tuple
from unittest.mock import AsyncMock, MagicMock, patch

from typing_extensions import override

from scaler.config.types.address import AddressConfig
from scaler.io.utility import deserialize, serialize
from scaler.protocol.capnp import (
    ClientDisconnect,
    ClientHeartbeat,
    ClientManagerStatus,
    Resource,
    TaskCancel,
    UnitShutdown,
    WorkerManagerHeartbeat,
)
from scaler.scheduler.controllers.client_controller import VanillaClientController
from scaler.scheduler.controllers.worker_manager_controller import WorkerManagerController
from scaler.utility.exceptions import ClientShutdownException
from scaler.utility.identifiers import ClientID, TaskID

CLIENT_TIMEOUT_SECONDS = 60
WALL_CLOCK_JUMP_SECONDS = 3600


def _run(coro: Coroutine[Any, Any, None]) -> None:
    return asyncio.new_event_loop().run_until_complete(coro)


class TestClientControllerDisconnect(unittest.TestCase):
    """A client that is gone must not keep its workers: a worker refuses an unforced cancel of a running task."""

    def test_disconnect_force_cancels_the_clients_tasks(self) -> None:
        controller = VanillaClientController(config_controller=MagicMock())

        cancelled: List[Tuple[ClientID, TaskCancel]] = []

        task_controller = MagicMock()

        async def on_task_cancel(client_id: ClientID, task_cancel: TaskCancel) -> None:
            cancelled.append((client_id, task_cancel))

        task_controller.on_task_cancel = on_task_cancel

        controller.register(
            binder=MagicMock(),
            binder_monitor=MagicMock(),
            object_controller=MagicMock(),
            task_controller=task_controller,
            worker_manager_controller=MagicMock(),
        )

        client_id = ClientID.generate_client_id()
        task_ids = [TaskID(b"running-task-0"), TaskID(b"running-task-1")]
        for task_id in task_ids:
            controller.on_task_begin(client_id, task_id)

        disconnect = controller._VanillaClientController__on_client_disconnect  # type: ignore[attr-defined]
        _run(disconnect(client_id))

        self.assertEqual(len(cancelled), len(task_ids))
        self.assertEqual({task_cancel.taskId for _client, task_cancel in cancelled}, set(task_ids))
        for _client, task_cancel in cancelled:
            # read it back the way the worker will: an unset flags field only becomes force=False on the wire
            on_the_wire = TaskCancel.from_bytes(task_cancel.to_bytes())
            self.assertTrue(
                on_the_wire.flags.force,
                "a dead client's tasks must be force-cancelled, or a running one keeps its worker",
            )


if __name__ == "__main__":
    unittest.main()


def _shutdown_targets(binder: AsyncMock) -> List[bytes]:
    return [call.args[0] for call in binder.send.call_args_list if isinstance(call.args[1], UnitShutdown)]


class TestClientControllerShutdown(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_drains_every_worker_manager_before_quitting(self) -> None:
        """A cluster shutdown tells every manager to shut down, and quits when the last manager reports it is gone."""
        config_controller = MagicMock()

        def get_config(path: str) -> Any:
            return False if path == "protected" else MagicMock()

        config_controller.get_config.side_effect = get_config
        worker_manager_controller = WorkerManagerController(config_controller, MagicMock())
        binder = AsyncMock()
        worker_manager_controller.register(binder, MagicMock(), MagicMock())

        controller = VanillaClientController(config_controller=config_controller)
        controller.register(
            binder=binder,
            binder_monitor=AsyncMock(),
            object_controller=MagicMock(),
            task_controller=MagicMock(),
            worker_manager_controller=worker_manager_controller,
        )

        sources = [b"manager-a", b"manager-b"]
        for source in sources:
            heartbeat = deserialize(serialize(WorkerManagerHeartbeat(workerManagerID=source, capabilities=[])))
            assert isinstance(heartbeat, WorkerManagerHeartbeat)
            await worker_manager_controller.on_heartbeat(source, heartbeat)

        await controller.on_client_disconnect(
            ClientID.generate_client_id(), ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.shutdown)
        )
        await worker_manager_controller.routine()  # managers are left, so the scheduler keeps serving
        self.assertEqual(_shutdown_targets(binder), sources, "every manager is told at once")

        binder.send.reset_mock()
        for source in sources:
            heartbeat = deserialize(serialize(WorkerManagerHeartbeat(workerManagerID=source, capabilities=[])))
            assert isinstance(heartbeat, WorkerManagerHeartbeat)
            await worker_manager_controller.on_heartbeat(source, heartbeat)
        self.assertEqual(_shutdown_targets(binder), sources, "every manager is told again on its heartbeat")

        await worker_manager_controller.on_disconnect_notification(b"manager-a")
        with self.assertRaises(ClientShutdownException):
            await worker_manager_controller.on_disconnect_notification(b"manager-b")


class TestClientControllerClock(unittest.IsolatedAsyncioTestCase):
    """The client timeout and the status seconds count the time that passed, whatever the wall clock does."""

    @override
    async def asyncSetUp(self) -> None:
        config_controller = MagicMock()
        config = {
            "advertised_object_storage_address": AddressConfig.from_string("tcp://127.0.0.1:2"),
            "client_timeout_seconds": CLIENT_TIMEOUT_SECONDS,
        }

        def get_config(path: str) -> Any:
            return config[path]

        config_controller.get_config.side_effect = get_config

        self.controller = VanillaClientController(config_controller=config_controller)
        self.controller.register(
            binder=AsyncMock(),
            binder_monitor=AsyncMock(),
            object_controller=MagicMock(),
            task_controller=MagicMock(),
            worker_manager_controller=MagicMock(),
        )

        self.client_id = ClientID.generate_client_id()
        heartbeat = deserialize(
            serialize(ClientHeartbeat(resource=Resource(cpu=0, rss=0), latencyMicroseconds=0, hostname="client"))
        )
        assert isinstance(heartbeat, ClientHeartbeat)
        await self.controller.on_heartbeat(self.client_id, heartbeat)

    async def test_a_wall_clock_jump_forward_keeps_the_client(self) -> None:
        with patch("time.time", return_value=time.time() + WALL_CLOCK_JUMP_SECONDS):
            await self.controller.routine()

        self.assertTrue(self.controller.has_client_id(self.client_id))

    async def test_a_wall_clock_jump_back_still_reports_the_client(self) -> None:
        with patch("time.time", return_value=time.time() - WALL_CLOCK_JUMP_SECONDS):
            # read it back as the monitor will, since the wire refuses a negative number of seconds
            (status,) = ClientManagerStatus.from_bytes(self.controller.get_status().to_bytes()).clients

        self.assertEqual(status.lastSeenSeconds, 0)
        self.assertEqual(status.connectedSeconds, 0)

    async def test_a_silent_client_is_disconnected(self) -> None:
        with patch("time.monotonic", return_value=time.monotonic() + CLIENT_TIMEOUT_SECONDS + 1):
            await self.controller.routine()

        self.assertFalse(self.controller.has_client_id(self.client_id))
