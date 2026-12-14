import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from scaler.config.defaults import DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS, DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES
from scaler.config.types.address import AddressConfig
from scaler.protocol.capnp import (
    BaseMessage,
    ObjectInstruction,
    ObjectMetadata,
    ProcessorStop,
    TaskResult,
    TaskResultType,
)
from scaler.utility.identifiers import ClientID, ObjectID, ProcessorID, TaskID, WorkerID
from scaler.worker.agent import processor_manager
from scaler.worker.agent.processor_manager import VanillaProcessorManager

UNUSED_ADDRESS = AddressConfig.from_string("tcp://127.0.0.1:1")


class TestDestroy(unittest.IsolatedAsyncioTestCase):
    async def test_a_connector_that_fails_to_close_does_not_spare_the_processor(self) -> None:
        """The worker owns the connectors and closes them itself: destroying the manager only kills its processors."""
        connector_external = AsyncMock()
        connector_external.destroy = MagicMock(side_effect=RuntimeError("cannot close"))

        manager = VanillaProcessorManager(
            identity=WorkerID(b"worker"),
            event_loop="builtin",
            address_internal=UNUSED_ADDRESS,
            scheduler_address=UNUSED_ADDRESS,
            preload=None,
            garbage_collect_interval_seconds=DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
            trim_memory_threshold_bytes=DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
            hard_processor_suspend=False,
            logging_paths=(),
            logging_level="INFO",
            telemetry_relay=False,
        )
        manager.register(
            heartbeat_manager=MagicMock(),
            task_manager=MagicMock(),
            profiling_manager=MagicMock(),
            connector_external=connector_external,
            binder_internal=AsyncMock(),
            connector_storage=AsyncMock(),
        )

        with patch.object(processor_manager, "ProcessorHolder") as holder_class:
            holder_class.return_value.initialized.return_value = True
            await manager.initialize()
            await manager.destroy("quit")

        holder_class.return_value.join_or_kill.assert_called_once_with()
        connector_external.destroy.assert_not_called()


class TestResume(unittest.IsolatedAsyncioTestCase):
    async def test_a_result_sent_while_the_replaced_processor_stops_is_forwarded(self) -> None:
        """A resumed processor's result that arrives while its predecessor stops still reaches the task manager."""
        task_id = TaskID.generate_task_id()
        task_manager = AsyncMock()
        binder_internal = AsyncMock()
        profiling_manager = MagicMock()
        profiling_manager.on_task_end.return_value.serialize.return_value = b""

        manager = VanillaProcessorManager(
            identity=WorkerID(b"worker"),
            event_loop="builtin",
            address_internal=UNUSED_ADDRESS,
            scheduler_address=UNUSED_ADDRESS,
            preload=None,
            garbage_collect_interval_seconds=DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
            trim_memory_threshold_bytes=DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
            hard_processor_suspend=False,
            logging_paths=(),
            logging_level="INFO",
            telemetry_relay=False,
        )
        manager.register(
            heartbeat_manager=MagicMock(),
            task_manager=task_manager,
            profiling_manager=profiling_manager,
            connector_external=AsyncMock(),
            binder_internal=binder_internal,
            connector_storage=AsyncMock(),
        )

        idle_holder = self.__holder(ProcessorID(b"idle"), task=None)
        suspended_holder = self.__holder(ProcessorID(b"suspended"), task=MagicMock(taskId=task_id))
        manager._current_holder = idle_holder
        manager._suspended_holders_by_task_id = {task_id: suspended_holder}
        await manager._can_accept_task_lock.acquire()

        result = TaskResult(taskId=task_id, resultType=TaskResultType.success, metadata=b"", results=[])

        async def finish_while_stopping(to: bytes, message: BaseMessage, *, detached: bool) -> None:
            if isinstance(message, ProcessorStop):
                await manager.on_task_result(ProcessorID(b"suspended"), result)

        binder_internal.send.side_effect = finish_while_stopping

        await manager.on_resume_task(task_id)

        task_manager.on_task_result.assert_awaited_once()

    @staticmethod
    def __holder(processor_id: ProcessorID, task: MagicMock | None) -> MagicMock:
        holder = MagicMock()
        holder.initialized.return_value = True
        holder.processor_id.return_value = processor_id
        holder.task.return_value = task
        holder.resume.return_value = True
        return holder


class TestCancel(unittest.IsolatedAsyncioTestCase):
    async def test_a_result_stored_by_a_processor_stopped_for_cancel_is_deleted(self) -> None:
        """A cancelled processor that finishes its task before it stops has its result deleted from object storage."""
        task_id = TaskID.generate_task_id()
        processor_id = ProcessorID(b"cancelled")
        connector_external = AsyncMock()
        connector_storage = AsyncMock()

        manager = VanillaProcessorManager(
            identity=WorkerID(b"worker"),
            event_loop="builtin",
            address_internal=UNUSED_ADDRESS,
            scheduler_address=UNUSED_ADDRESS,
            preload=None,
            garbage_collect_interval_seconds=DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
            trim_memory_threshold_bytes=DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
            hard_processor_suspend=False,
            logging_paths=(),
            logging_level="INFO",
            telemetry_relay=False,
        )
        manager.register(
            heartbeat_manager=MagicMock(),
            task_manager=AsyncMock(),
            profiling_manager=MagicMock(),
            connector_external=connector_external,
            binder_internal=AsyncMock(),
            connector_storage=connector_storage,
        )

        busy_holder = MagicMock()
        busy_holder.initialized.return_value = True
        busy_holder.processor_id.return_value = processor_id
        busy_holder.task.return_value = MagicMock(taskId=task_id)
        manager._current_holder = busy_holder
        manager._holders_by_processor_id = {processor_id: busy_holder}

        with patch.object(processor_manager, "ProcessorHolder"):
            await manager.on_cancel_task(task_id)

        result_object_id = ObjectID.generate_object_id(ClientID(b"client"))
        await manager.on_internal_object_instruction(
            processor_id,
            ObjectInstruction(
                instructionType=ObjectInstruction.ObjectInstructionType.create,
                objectUser=ClientID(b"client"),
                objectMetadata=ObjectMetadata(
                    objectIds=(result_object_id,),
                    objectTypes=(ObjectMetadata.ObjectContentType.object,),
                    objectNames=(b"",),
                ),
            ),
        )

        connector_storage.delete_object.assert_awaited_once_with(result_object_id)
        connector_external.send.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
