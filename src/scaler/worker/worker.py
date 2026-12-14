import asyncio
import logging
import multiprocessing
import pathlib
import sys
import time
import uuid
from typing import Callable, Dict, List, Optional, Tuple

from opentelemetry import trace
from opentelemetry.trace import Span, Status, StatusCode

from scaler.config.common.security import SecurityConfig
from scaler.config.defaults import PROFILING_INTERVAL_SECONDS, WORKER_EXIT_NOTIFICATION_TIMEOUT_SECONDS
from scaler.config.types.address import AddressConfig, SocketType
from scaler.io import ymq
from scaler.io.mixins import (
    AsyncBinder,
    AsyncConnector,
    AsyncObjectStorageConnector,
    ConnectorRemoteType,
    NetworkBackend,
)
from scaler.io.network_backends import get_network_backend_from_env
from scaler.protocol.capnp import (
    BaseMessage,
    ObjectInstruction,
    ProcessorInitialized,
    Task,
    TaskCancel,
    TaskLog,
    TaskResult,
    TelemetryBatch,
    TraceContext,
    UnitAdmit,
    UnitShutdown,
    WorkerDisconnectNotification,
    WorkerHeartbeatEcho,
)
from scaler.utility.event_loop import create_async_loop_routine, register_event_loop, run_task_forever
from scaler.utility.exceptions import ObjectStorageException
from scaler.utility.identifiers import ProcessorID, WorkerID, WorkerManagerID
from scaler.utility.process_bootstrap import bootstrap_process
from scaler.utility.semantic_conventions import (
    UNIT_ID_ATTRIBUTE,
    WORKER_ADMITTED_EVENT,
    WORKER_ID_ATTRIBUTE,
    WORKER_MANAGER_ID_ATTRIBUTE,
    WORKER_REFUSED_EVENT,
    WORKER_START_SPAN,
)
from scaler.utility.signal_handler import install_async_shutdown_handler
from scaler.utility.telemetry import (
    ServiceName,
    TelemetryService,
    extract_trace_context,
    relay_routines,
    send_remaining_telemetry,
)
from scaler.worker.agent.heartbeat_manager import VanillaHeartbeatManager
from scaler.worker.agent.processor_manager import VanillaProcessorManager
from scaler.worker.agent.profiling_manager import VanillaProfilingManager
from scaler.worker.agent.task_manager import VanillaTaskManager
from scaler.worker.agent.timeout_manager import VanillaTimeoutManager
from scaler.worker.agent.unit_handshake import say_hello_until_admitted

logger = logging.getLogger(__name__)

tracer = trace.get_tracer(__name__)

# YMQ errors that mean the scheduler connection is already gone.
_EXPECTED_TEARDOWN_ERROR_CODES = frozenset(
    {ymq.ErrorCode.ConnectionLost, ymq.ErrorCode.ConnectorSocketClosedByRemoteEnd, ymq.ErrorCode.SocketStopRequested}
)


class Worker(multiprocessing.get_context("spawn").Process):  # type: ignore
    def __init__(
        self,
        event_loop: str,
        name: str,
        address: AddressConfig,
        object_storage_address: Optional[AddressConfig],
        preload: Optional[str],
        capabilities: Dict[str, int],
        io_threads: int,
        task_queue_size: int,
        heartbeat_interval_seconds: int,
        garbage_collect_interval_seconds: int,
        trim_memory_threshold_bytes: int,
        death_timeout_seconds: int,
        hard_processor_suspend: bool,
        telemetry_relay: bool,
        otlp_endpoint: Optional[str],
        logging_paths: Tuple[str, ...],
        logging_level: str,
        worker_manager_id: WorkerManagerID,
        worker_manager_address: AddressConfig,
        unit_id: str,
        trace_context: TraceContext,
        deterministic_worker_ids: bool = False,
        security_config: Optional[SecurityConfig] = None,
    ) -> None:
        super().__init__(name="Agent")

        self._event_loop = event_loop
        self._name = name
        self._address = address
        self._object_storage_address = object_storage_address
        self._preload = preload
        self._capabilities = capabilities
        self._io_threads = io_threads
        self._task_queue_size = task_queue_size
        self._security_config = security_config

        if deterministic_worker_ids:
            self._ident = WorkerID(name.encode())
        else:
            self._ident = WorkerID.generate_worker_id(name)

        self._address_internal: Optional[AddressConfig] = None

        self._task_queue_size = task_queue_size
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        self._garbage_collect_interval_seconds = garbage_collect_interval_seconds
        self._trim_memory_threshold_bytes = trim_memory_threshold_bytes
        self._death_timeout_seconds = death_timeout_seconds
        self._hard_processor_suspend = hard_processor_suspend
        self._telemetry_relay = telemetry_relay
        self._otlp_endpoint = otlp_endpoint

        self._logging_paths = logging_paths
        self._logging_level = logging_level
        self._worker_manager_id = worker_manager_id
        self._worker_manager_address = worker_manager_address
        self._unit_id = unit_id
        self._trace_context = trace_context  # the reconcile that started this worker, which its start span nests under
        self._start_span: Optional[Span] = None  # from process start to the first heartbeat echo
        self._process_start_time_ns: Optional[int] = None  # set by start(), in the parent process

        self._backend: Optional[NetworkBackend] = None
        self._connector_external: Optional[AsyncConnector] = None
        self._connector_manager: Optional[AsyncConnector] = None
        self._binder_internal: Optional[AsyncBinder] = None
        self._connector_storage: Optional[AsyncObjectStorageConnector] = None
        self._task_manager: VanillaTaskManager
        self._heartbeat_manager: VanillaHeartbeatManager
        self._profiling_manager: VanillaProfilingManager
        self._processor_manager: Optional[VanillaProcessorManager] = None

        # True once the scheduler has acknowledged us at least once. Used to distinguish "the
        # scheduler was never reachable" from "the scheduler connection dropped after having worked",
        # since both surface as the same ConnectorSocketClosedByRemoteEnd error.
        self._connected_to_scheduler = False

        # Set by the manager's UnitAdmit: the worker dials the scheduler only after it.
        self._admitted = asyncio.Event()

    @property
    def identity(self) -> WorkerID:
        return self._ident

    def run(self) -> None:
        self._loop = asyncio.new_event_loop()
        exit_code = run_task_forever(self._loop, self._run(), cleanup_callback=self._cleanup)
        if exit_code:
            sys.exit(exit_code)

    async def _run(self) -> int:
        exit_code = 0
        try:
            self.__initialize()

            self._task = self._loop.create_task(self.__main_loop())
            self.__register_signal()
            await self._task
        except asyncio.CancelledError:
            logger.info(f"{self.identity!r}: cancelled, shutting down")
        except ObjectStorageException as e:
            # Nobody asked this worker to stop; it gave up because it could not reach a
            # dependency it needs to do its job, so this is an anomaly worth a nonzero exit.
            logger.warning(f"{self.identity!r}: object storage exception: {e}")
            exit_code = 1
        except ymq.YMQException as e:
            if e.code == ymq.ErrorCode.ConnectorSocketClosedByRemoteEnd:
                if self._connected_to_scheduler:
                    # The scheduler connection was dropped after having worked (e.g. scale-down),
                    # which is a normal teardown condition out of our control.
                    logger.info(f"{self.identity!r}: connector socket closed by remote end: {e}")
                else:
                    # We exhausted our connect retries without ever reaching the scheduler: an
                    # unreachable dependency at startup, worth a nonzero exit.
                    logger.warning(f"{self.identity!r}: never connected to scheduler, retries exhausted: {e}")
                    exit_code = 1
            elif e.code == ymq.ErrorCode.SocketStopRequested:
                # A YMQ socket (e.g. the internal binder) was shut down via `disconnect`/teardown
                # while a send or recv driven by one of the loops above was still in flight. Like
                # ConnectorSocketClosedByRemoteEnd, this is an expected teardown condition that is
                # out of our control.
                logger.info(f"{self.identity!r}: a YMQ socket was shut down during teardown: {e}")
            else:
                logger.exception(f"{self.identity!r}: failed with unhandled exception:\n{e}")
                exit_code = 1
        except TimeoutError as e:
            # The worker decided on its own that it is orphaned (no heartbeat from the scheduler
            # within death_timeout_seconds), not that anyone asked it to stop: an anomaly worth a
            # nonzero exit.
            logger.warning(f"{self.identity!r}: {str(e)}")
            exit_code = 1
        except Exception as e:
            logger.exception(f"{self.identity!r}: failed with unhandled exception:\n{e}")
            exit_code = 1
        finally:
            try:
                await self.__teardown()
            except Exception as e:
                # Teardown failing is itself an anomaly; don't let it mask a more specific exit code.
                logger.exception(f"{self.identity!r}: teardown failed: {e}")
                exit_code = exit_code or 1

        logger.info(f"{self.identity!r}: quit")
        return exit_code

    def _cleanup(self) -> None:
        # the storage connector has asyncio resources that need to be cleaned up
        # before the event loop is closed
        if self._connector_storage is not None:
            self._connector_storage.destroy()

    def start(self) -> None:
        # the start span opens in the child after imports and setup, so it takes its start time from here
        self._process_start_time_ns = time.time_ns()
        super().start()

    def __initialize(self) -> None:
        bootstrap_process(
            telemetry_service=TelemetryService(
                ServiceName.WORKER,
                {
                    WORKER_ID_ATTRIBUTE: self._ident.decode(),
                    WORKER_MANAGER_ID_ATTRIBUTE: self._worker_manager_id.decode(),
                    UNIT_ID_ATTRIBUTE: self._unit_id,
                },
                relay=self._telemetry_relay,
                otlp_endpoint=self._otlp_endpoint,
            )
        )
        register_event_loop(self._event_loop)

        self._start_span = tracer.start_span(
            WORKER_START_SPAN,
            context=extract_trace_context(self._trace_context),
            attributes={WORKER_ID_ATTRIBUTE: self._ident.decode()},
            start_time=self._process_start_time_ns,
        )

        self._backend = get_network_backend_from_env(io_threads=self._io_threads)

        self._address_internal = self._backend.create_internal_address(
            f"scaler_worker_{uuid.uuid4().hex}", same_process=False
        )

        self._connector_external = self._backend.create_async_connector(
            identity=self._ident, callback=self.__on_receive_external
        )

        # The manager knows this worker by the unit id it chose, not by the worker id the scheduler sees.
        self._connector_manager = self._backend.create_async_connector(
            identity=self._unit_id.encode(), callback=self.__on_receive_manager
        )

        self._binder_internal = self._backend.create_async_binder(
            identity=self._ident, callback=self.__on_receive_internal
        )

        self._connector_storage = self._backend.create_async_object_storage_connector(identity=self._ident)

        self._heartbeat_manager = VanillaHeartbeatManager(
            object_storage_address=self._object_storage_address,
            capabilities=self._capabilities,
            task_queue_size=self._task_queue_size,
            worker_manager_id=self._worker_manager_id,
            security_config=self._security_config,
        )

        self._profiling_manager = VanillaProfilingManager()
        self._task_manager = VanillaTaskManager(on_drained=self.__on_drained)
        self._timeout_manager = VanillaTimeoutManager(
            death_timeout_seconds=self._death_timeout_seconds, on_timeout=self.__on_scheduler_timeout
        )
        self._manager_timeout_manager = VanillaTimeoutManager(
            death_timeout_seconds=self._death_timeout_seconds, on_timeout=self.__on_manager_timeout
        )
        self._processor_manager = VanillaProcessorManager(
            identity=self._ident,
            event_loop=self._event_loop,
            address_internal=self._address_internal,
            scheduler_address=self._address,
            preload=self._preload,
            garbage_collect_interval_seconds=self._garbage_collect_interval_seconds,
            trim_memory_threshold_bytes=self._trim_memory_threshold_bytes,
            hard_processor_suspend=self._hard_processor_suspend,
            telemetry_relay=self._telemetry_relay,
            logging_paths=self._logging_paths,
            logging_level=self._logging_level,
            security_config=self._security_config,
        )

        # register
        self._task_manager.register(connector=self._connector_external, processor_manager=self._processor_manager)
        self._heartbeat_manager.register(
            connector_external=self._connector_external,
            connector_manager=self._connector_manager,
            connector_storage=self._connector_storage,
            worker_task_manager=self._task_manager,
            timeout_manager=self._timeout_manager,
            processor_manager=self._processor_manager,
        )
        self._processor_manager.register(
            heartbeat_manager=self._heartbeat_manager,
            task_manager=self._task_manager,
            profiling_manager=self._profiling_manager,
            connector_external=self._connector_external,
            binder_internal=self._binder_internal,
            connector_storage=self._connector_storage,
        )

    async def __on_receive_external(self, message: BaseMessage) -> None:
        assert self._processor_manager is not None

        if isinstance(message, WorkerHeartbeatEcho):
            self._connected_to_scheduler = True
            self.__end_start_span(StatusCode.OK)
            await self._heartbeat_manager.on_heartbeat_echo(message)
            return

        if isinstance(message, Task):
            await self._task_manager.on_task_new(message)
            return

        if isinstance(message, TaskCancel):
            await self._task_manager.on_cancel_task(message)
            return

        if isinstance(message, ObjectInstruction):
            await self._processor_manager.on_external_object_instruction(message)
            return

        raise TypeError(f"Unknown {message=}")

    async def __on_receive_manager(self, message: BaseMessage) -> None:
        if isinstance(message, WorkerHeartbeatEcho):
            self._manager_timeout_manager.update_last_seen_time()
            return

        if isinstance(message, UnitAdmit):
            self._manager_timeout_manager.update_last_seen_time()
            if not self._admitted.is_set() and self._start_span is not None:
                self._start_span.add_event(WORKER_ADMITTED_EVENT)
            self._admitted.set()
            return

        if isinstance(message, UnitShutdown) and not self._admitted.is_set():
            logger.info(f"{self.identity!r}: the worker manager refused this unit, quitting")
            if self._start_span is not None:
                self._start_span.add_event(WORKER_REFUSED_EVENT)
            self.__end_start_span(StatusCode.UNSET)  # the manager's decision, not a fault
            self._task.cancel()
            return

        if isinstance(message, UnitShutdown):
            self.__drain("the worker manager asked")
            return

        logger.error(f"{self.identity!r}: unknown message from the worker manager: {message}")

    def __on_scheduler_timeout(self) -> None:
        raise TimeoutError("timeout when connect to scheduler, quitting")

    def __on_manager_timeout(self) -> None:
        if not self._admitted.is_set():
            raise TimeoutError("no answer from the worker manager to this unit's hello, quitting")
        self.__drain("no heartbeat echo from the worker manager")

    def __drain(self, reason: str) -> None:
        if self._task_manager.is_draining():
            return

        logger.info(f"{self.identity!r}: draining: {reason}")
        self._task_manager.drain()

    def __on_drained(self) -> None:
        logger.info(f"{self.identity!r}: drained, quitting")
        self._task.cancel()

    async def __on_receive_internal(self, processor_id_bytes: bytes, message: BaseMessage) -> None:
        assert self._processor_manager is not None and self._connector_external is not None
        processor_id = ProcessorID(processor_id_bytes)

        if isinstance(message, ProcessorInitialized):
            await self._processor_manager.on_processor_initialized(processor_id, message)
            return

        if isinstance(message, ObjectInstruction):
            await self._processor_manager.on_internal_object_instruction(processor_id, message)
            return

        if isinstance(message, TaskLog):
            await self._connector_external.send(message, detached=True)
            return

        if isinstance(message, TelemetryBatch):
            assert self._connector_manager is not None
            await self._connector_manager.send(message, detached=True)  # a processor's telemetry, relayed up
            return

        if isinstance(message, TaskResult):
            await self._processor_manager.on_task_result(processor_id, message)
            return

        raise TypeError(f"Unknown message from {processor_id!r}: {message}")

    async def __main_loop(self) -> None:
        assert self._connector_manager is not None

        await self._connector_manager.connect(
            self._worker_manager_address, ConnectorRemoteType.Binder, security_config=self._security_config
        )
        await asyncio.gather(
            create_async_loop_routine(self._connector_manager.routine, 0),
            create_async_loop_routine(self._manager_timeout_manager.routine, 1),
            *relay_routines(self._connector_manager),
            self.__serve_once_admitted(),
        )

    async def __serve_once_admitted(self) -> None:
        assert self._connector_external is not None and self._connector_manager is not None
        assert self._binder_internal is not None and self._connector_storage is not None
        assert self._processor_manager is not None and self._address_internal is not None

        await say_hello_until_admitted(self._connector_manager, self._admitted, self._heartbeat_interval_seconds)

        await self._connector_external.connect(
            self._address, ConnectorRemoteType.Binder, security_config=self._security_config
        )
        await self._binder_internal.bind(self._address_internal)

        if self._object_storage_address is not None:
            # With a manually set storage address, immediately connect to the object storage server.
            await self._connector_storage.connect(self._object_storage_address, security_config=self._security_config)

        await asyncio.gather(
            self._processor_manager.initialize(),
            create_async_loop_routine(self._connector_external.routine, 0),
            create_async_loop_routine(self._connector_storage.routine, 0),
            create_async_loop_routine(self._binder_internal.routine, 0),
            create_async_loop_routine(self._heartbeat_manager.routine, self._heartbeat_interval_seconds),
            create_async_loop_routine(self._timeout_manager.routine, 1),
            create_async_loop_routine(self._task_manager.routine, 0),
            create_async_loop_routine(self._profiling_manager.routine, PROFILING_INTERVAL_SECONDS),
        )

    def __end_start_span(self, status: StatusCode) -> None:
        if self._start_span is None:
            return
        self._start_span.set_status(Status(status))
        self._start_span.end()
        self._start_span = None

    async def __teardown(self) -> None:
        # Guarded with `is not None` throughout: this runs even when __initialize failed partway
        # through, so some of these may never have been created.
        self.__end_start_span(StatusCode.ERROR)  # still open: the worker never reached the scheduler
        if self._task_manager is not None:
            self._task_manager.end_task_spans()

        # The scheduler re-dispatches our tasks on this notification instead of waiting out the heartbeat timeout.
        # A unit never admitted never dialed the scheduler.
        if self._admitted.is_set():
            await self.__send_exit_notification(self._connector_external, "scheduler")

        failed_to_destroy: List[str] = []
        if self._processor_manager is not None:
            # before binder_internal goes, so ProcessorStop still reaches the processors
            try:
                await self._processor_manager.destroy("quit")
            except Exception as e:
                logger.exception(f"{self.identity!r}: failed to destroy processor_manager: {e}")
                failed_to_destroy.append("processor_manager")

        destroyables: List[Tuple[str, Callable[[], None]]] = []
        if self._connector_external is not None:
            destroyables.append(("connector_external", self._connector_external.destroy))
        if self._binder_internal is not None:
            destroyables.append(("binder_internal", self._binder_internal.destroy))
        if self._connector_storage is not None:
            destroyables.append(("connector_storage", self._connector_storage.destroy))
        failed_to_destroy += self.__destroy_each(destroyables)

        await send_remaining_telemetry(self._connector_manager)  # ahead of the exit notification, on the same socket

        # The manager reaps this process on this notification, so it goes last: on Windows the reap is
        # TerminateProcess, which would orphan processors still running.
        await self.__send_exit_notification(self._connector_manager, "manager")
        if self._connector_manager is not None:
            failed_to_destroy += self.__destroy_each([("connector_manager", self._connector_manager.destroy)])

        if (
            self._address_internal is not None
            and self._address_internal.type == SocketType.ipc
            and not self._address_internal.host.startswith("\\\\.\\pipe\\")
        ):
            # Windows named pipes have no filesystem entry to remove; only unlink Unix-domain-socket paths.
            pathlib.Path(self._address_internal.host).unlink(missing_ok=True)

        if failed_to_destroy:
            raise RuntimeError(f"failed to destroy {', '.join(failed_to_destroy)}")

    def __register_signal(self) -> None:
        install_async_shutdown_handler(self._loop, self.__destroy)

    def __destroy_each(self, destroyables: List[Tuple[str, Callable[[], None]]]) -> List[str]:
        """Destroy each resource, and return the names of those that failed."""
        failed_to_destroy = []
        for name, destroy in destroyables:
            try:
                destroy()
            except Exception as e:
                # One resource failing must not skip the ones after it, so keep going and report at the end.
                logger.exception(f"{self.identity!r}: failed to destroy {name}: {e}")
                failed_to_destroy.append(name)
        return failed_to_destroy

    async def __send_exit_notification(self, connector: Optional[AsyncConnector], peer: str) -> None:
        if connector is None:
            return

        try:
            async with asyncio.timeout(WORKER_EXIT_NOTIFICATION_TIMEOUT_SECONDS):
                await connector.send(WorkerDisconnectNotification(), detached=False)
        except ymq.YMQException as e:
            if e.code not in _EXPECTED_TEARDOWN_ERROR_CODES:
                raise
            logger.info(f"{self.identity!r}: could not notify the {peer} of exit: {e}")
        except TimeoutError:
            logger.warning(
                f"{self.identity!r}: could not notify the {peer} of exit within "
                f"{WORKER_EXIT_NOTIFICATION_TIMEOUT_SECONDS}s, quitting anyway"
            )

    def __destroy(self) -> None:
        self._task.cancel()
