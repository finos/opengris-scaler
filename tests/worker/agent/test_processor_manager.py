import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from scaler.config.defaults import DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS, DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES
from scaler.config.types.address import AddressConfig
from scaler.utility.identifiers import WorkerID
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


if __name__ == "__main__":
    unittest.main()
