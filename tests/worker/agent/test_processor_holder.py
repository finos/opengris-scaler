import asyncio
import time
import unittest
from typing import List

import psutil
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from typing_extensions import override

from scaler.cluster.object_storage_server import ObjectStorageServerProcess
from scaler.config.defaults import (
    DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
    DEFAULT_PROCESSOR_KILL_DELAY_SECONDS,
    DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
)
from scaler.config.types.address import AddressConfig
from scaler.io.mixins import AsyncBinder
from scaler.io.network_backends import get_network_backend_from_env
from scaler.protocol.capnp import BaseMessage, OtelBatch, ProcessorInitialized, ProcessorStop
from scaler.utility.logging.utility import setup_logger
from scaler.worker.agent.processor_holder import ProcessorHolder
from tests.utility.utility import logging_test_name

START_TIMEOUT_SECONDS = 60
RELAY_TIMEOUT_SECONDS = 5
POLL_INTERVAL_SECONDS = 0.05


class TestProcessorHolderKill(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.object_storage = ObjectStorageServerProcess(
            bind_address=AddressConfig.from_string("tcp://127.0.0.1:0"),
            identity="ObjectStorageServer",
            logging_paths=("/dev/stdout",),
            logging_config_file=None,
            logging_level="INFO",
        )
        self.object_storage.start()
        self.addCleanup(self.object_storage.join)
        self.addCleanup(self.object_storage.kill)
        self.object_storage_address = self.object_storage.wait_until_ready()

    @override
    async def asyncSetUp(self) -> None:
        self.initialized: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
        self.relayed: List[OtelBatch] = []

        async def on_receive(source: bytes, message: BaseMessage) -> None:
            if isinstance(message, ProcessorInitialized):
                self.initialized.set_result(source)
            elif isinstance(message, OtelBatch):
                self.relayed.append(message)

        backend = get_network_backend_from_env(io_threads=1)
        self.addCleanup(backend.destroy)
        self.agent = backend.create_async_binder(identity=b"agent", callback=on_receive)
        await self.agent.bind(AddressConfig.from_string("tcp://127.0.0.1:0"))
        agent_routine = asyncio.ensure_future(self.__run_forever(self.agent))
        self.addCleanup(self.agent.destroy)
        self.addCleanup(agent_routine.cancel)

    async def test_an_idle_processor_exits_through_its_own_teardown(self) -> None:
        """An idle processor sent ProcessorStop exits cleanly, without join_or_kill() falling back to a kill."""
        holder = self.__start_processor()
        processor_id = await asyncio.wait_for(self.initialized, START_TIMEOUT_SECONDS)

        start = time.monotonic()
        await self.agent.send(processor_id, ProcessorStop(), detached=False)
        holder.join_or_kill()

        self.assertEqual(holder.exitcode(), 0, "a killed process exits with a signal or TerminateProcess code")
        self.assertLess(time.monotonic() - start, DEFAULT_PROCESSOR_KILL_DELAY_SECONDS, "it fell back to a kill")

    async def test_a_stopped_processor_relays_the_telemetry_it_holds(self) -> None:
        """A processor sent ProcessorStop before any task relays what it logged since it started."""
        holder = self.__start_processor(otel_relay=True)
        processor_id = await asyncio.wait_for(self.initialized, START_TIMEOUT_SECONDS)

        await self.agent.send(processor_id, ProcessorStop(), detached=False)
        holder.join_or_kill()

        deadline = time.monotonic() + RELAY_TIMEOUT_SECONDS
        while not any("connecting to object storage" in body for body in self.__relayed_log_bodies()):
            self.assertLess(time.monotonic(), deadline, "the processor relayed no startup log")
            await asyncio.sleep(POLL_INTERVAL_SECONDS)

    async def test_kill_ends_a_processor_that_has_not_connected(self) -> None:
        """kill() ends a processor at once, before it connects to the agent and can receive ProcessorStop."""
        holder = self.__start_processor()

        start = time.monotonic()
        holder.kill()

        # psutil's is_running() can be True after the exit: Windows lists an exited process for a moment
        self.assertNotIn(holder.exitcode(), (None, 0), "it did not kill the processor")
        self.assertLess(time.monotonic() - start, DEFAULT_PROCESSOR_KILL_DELAY_SECONDS, "it waited for an exit")

    def __relayed_log_bodies(self) -> List[str]:
        bodies: List[str] = []
        for batch in self.relayed:
            if OtelBatch.Signal(batch.signal) != OtelBatch.Signal.logs:
                continue
            for resource_logs in ExportLogsServiceRequest.FromString(bytes(batch.payload)).resource_logs:
                for scope_logs in resource_logs.scope_logs:
                    bodies.extend(record.body.string_value for record in scope_logs.log_records)
        return bodies

    def __start_processor(self, otel_relay: bool = False) -> ProcessorHolder:
        assert self.agent.address is not None
        holder = ProcessorHolder(
            event_loop="builtin",
            agent_address=self.agent.address,
            scheduler_address=self.agent.address,
            object_storage_address=self.object_storage_address,
            preload=None,
            garbage_collect_interval_seconds=DEFAULT_GARBAGE_COLLECT_INTERVAL_SECONDS,
            trim_memory_threshold_bytes=DEFAULT_TRIM_MEMORY_THRESHOLD_BYTES,
            hard_suspend=False,
            logging_paths=("/dev/stdout",),
            logging_level="INFO",
            otel_relay=otel_relay,
        )
        self.addCleanup(self.__kill_if_alive, holder.process())
        return holder

    @staticmethod
    def __kill_if_alive(process: psutil.Process) -> None:
        try:
            process.kill()
        except psutil.NoSuchProcess:
            pass

    @staticmethod
    async def __run_forever(agent: AsyncBinder) -> None:
        while True:
            await agent.routine()
