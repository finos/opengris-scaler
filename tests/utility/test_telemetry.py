import asyncio
import multiprocessing
import os
import sys
import time
import unittest
from typing import Callable, List, Optional, Set
from unittest import mock

from opentelemetry import baggage, context, trace
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.trace.v1.trace_pb2 import Status
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags
from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.cluster.combo import _run_native_worker_manager
from scaler.cluster.object_storage_server import ObjectStorageServerProcess
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.types.address import AddressConfig, SocketType
from scaler.protocol.capnp import TelemetryBatch
from scaler.utility.identifiers import WorkerManagerID
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import OS_PICKED_PORT
from scaler.worker_manager.native.worker_manager import NativeWorkerManager
from tests.utility.otlp_receiver import OTLPReceiver, ReceivedLog
from tests.utility.utility import logging_test_name
from tests.worker_manager.test_nesting import UNIT_ID, _FakeParent

TELEMETRY_TIMEOUT_SECONDS = 30
POLL_SECONDS = 0.1

CLIENT_TRACE_ID = 0x0123456789ABCDEF0123456789ABCDEF
CLIENT_SPAN_ID = 0x0123456789ABCDEF

TASK_COUNT = 20

# a task argument large enough to go through the object storage server
OBJECT_BYTES = 1000

PROCESSOR_FETCH = "scaler.processor.fetch_objects"

# a few relay send intervals and export delays
RELAY_SETTLE_SECONDS = 3

# Windows stops a worker or processor with TerminateProcess, which drops the telemetry it has not exported yet
WINDOWS_STOP_LOSES_TELEMETRY = "Windows stops workers and processors without letting them flush"

# the parent's create_unit span, as a cloud worker manager passes it to a unit in TRACEPARENT
PARENT_CREATE_UNIT_TRACE_ID = 0x00112233445566778899AABBCCDDEEFF
PARENT_CREATE_UNIT_SPAN_ID = 0x0011223344556677

# export within a fraction of a second, so a test waits on the cluster, not on the SDK's default 5s and 60s intervals
FAST_EXPORT_ENVIRONMENT = {
    "OTEL_METRIC_EXPORT_INTERVAL": "200",
    "OTEL_BSP_SCHEDULE_DELAY": "100",
    "OTEL_BLRP_SCHEDULE_DELAY": "100",
}


def wait_for(condition: Callable[[], bool], description: str) -> None:
    deadline = time.monotonic() + TELEMETRY_TIMEOUT_SECONDS
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {description}")
        time.sleep(POLL_SECONDS)


def traced_work(value: int) -> int:
    with trace.get_tracer(__name__).start_as_current_span("user.work"):
        return value + 1


def nested_submit(address: str) -> str:
    """Submit a task from a client nested in this one, and return that client's ID."""
    with Client(address=address) as nested_client:
        nested_client.submit(traced_work, 1).result()
        return nested_client.identity.decode()


def failing_work() -> None:
    raise ValueError("task failed on purpose")


def kill_own_processor() -> None:
    os._exit(1)


def assert_object_storage_telemetry(test: unittest.TestCase, receiver: OTLPReceiver, relayed: bool) -> None:
    """The object storage server's get span nests under a processor's fetch span, and its metrics arrived.

    The scheduler's forwarder posts relayed telemetry with urllib, the server's own exporter with curl.
    """
    wait_for(
        lambda: bool(receiver.spans_named("scaler.object_storage.get") and receiver.spans_named(PROCESSOR_FETCH)),
        "the object storage get span and the processor fetch span",
    )
    fetch_span_ids = {fetch.span.span_id for fetch in receiver.spans_named(PROCESSOR_FETCH)}
    gets = receiver.spans_named("scaler.object_storage.get")
    test.assertEqual({get.service_name for get in gets}, {"scaler-object-storage"})
    test.assertTrue(any(get.span.parent_span_id in fetch_span_ids for get in gets))
    test.assertEqual({"urllib" in get.user_agent for get in gets}, {relayed})

    expected = {"scaler.object_storage.requests", "scaler.object_storage.objects", "scaler.object_storage.bytes"}
    wait_for(lambda: expected <= set(receiver.metric_names), f"metrics {expected}")


def client_parent_context() -> context.Context:
    """A remote span with baggage, as a client whose caller is traced would have."""
    span_context = SpanContext(
        trace_id=CLIENT_TRACE_ID, span_id=CLIENT_SPAN_ID, is_remote=True, trace_flags=TraceFlags(TraceFlags.SAMPLED)
    )
    return baggage.set_baggage("job", "backtest-42", trace.set_span_in_context(NonRecordingSpan(span_context)))


class TestTelemetry(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.receiver = OTLPReceiver()
        self.receiver.start()
        self.addCleanup(self.receiver.stop)

        # spawned cluster processes read the environment when they start
        environment = mock.patch.dict(
            os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": self.receiver.endpoint, **FAST_EXPORT_ENVIRONMENT}
        )
        environment.start()
        self.addCleanup(environment.stop)

        self.cluster = SchedulerClusterCombo(n_workers=1)
        self.addCleanup(self.cluster.shutdown)

    def test_scheduler_exports_cluster_metrics(self) -> None:
        """The scheduler exports task, worker, and event loop metrics to the OTLP endpoint."""
        with Client(address=self.cluster.get_address()) as client:
            self.assertEqual(client.submit(pow, 2, 3).result(), 8)

        expected = {"scaler.scheduler.tasks", "scaler.scheduler.workers", "scaler.scheduler.event_loop.lag"}
        wait_for(lambda: expected <= set(self.receiver.metric_names), f"metrics {expected}")

    def test_the_object_storage_server_spans_a_processors_fetch_and_exports_its_metrics(self) -> None:
        """With an endpoint of its own, the object storage server exports a span per fetch, under the processor's."""
        with Client(address=self.cluster.get_address()) as client:
            self.assertEqual(client.submit(len, b"x" * OBJECT_BYTES).result(), OBJECT_BYTES)

        assert_object_storage_telemetry(self, self.receiver, relayed=False)

    def test_scheduler_logs_worker_connect_as_event(self) -> None:
        """A worker connecting is a log record with the worker and worker manager IDs as attributes."""
        wait_for(lambda: bool(self.receiver.logs_with_event("scaler.worker.connected")), "worker connected event")

        event = self.receiver.logs_with_event("scaler.worker.connected")[0]
        self.assertEqual(event.service_name, "scaler-scheduler")
        self.assertTrue(str(event.attributes["scaler.worker.id"]).startswith("Worker|"))
        self.assertIn("scaler.worker_manager.id", event.attributes)

    def test_argument_deserialization_is_its_own_span_under_execute(self) -> None:
        """A processor deserializes each task's own copy of its arguments in a span of its own, under execute."""
        with Client(address=self.cluster.get_address()) as client:
            self.assertEqual(client.submit(len, b"x" * OBJECT_BYTES).result(), OBJECT_BYTES)

        span_names = ["scaler.processor.execute", "scaler.processor.deserialize_arguments"]
        wait_for(lambda: all(self.receiver.spans_named(name) for name in span_names), f"spans {span_names}")

        (execute,) = self.receiver.spans_named("scaler.processor.execute")
        (deserialize,) = self.receiver.spans_named("scaler.processor.deserialize_arguments")
        self.assertEqual(deserialize.span.parent_span_id, execute.span.span_id)

    def test_task_spans_nest_from_client_to_user_code(self) -> None:
        """A task's spans form one trace: client parent, scheduler, worker, processor, then the user's own span."""
        token = context.attach(client_parent_context())
        try:
            with Client(address=self.cluster.get_address()) as client:
                self.assertEqual(client.submit(traced_work, 1).result(), 2)
                client_id = client.identity.decode()
        finally:
            context.detach(token)

        span_names = ["scaler.scheduler.task", "scaler.worker.task", "scaler.processor.execute", "user.work"]
        wait_for(lambda: all(self.receiver.spans_named(name) for name in span_names), f"spans {span_names}")

        spans = [self.receiver.spans_named(name)[0] for name in span_names]
        for span in spans:
            self.assertEqual(int.from_bytes(span.span.trace_id, "big"), CLIENT_TRACE_ID, span.name)
            self.assertEqual(span.attributes.get("job"), "backtest-42", span.name)
            self.assertEqual(span.attributes.get("scaler.client.id"), client_id, span.name)

        self.assertEqual(int.from_bytes(spans[0].span.parent_span_id, "big"), CLIENT_SPAN_ID)
        for parent, child in zip(spans, spans[1:]):
            self.assertEqual(child.span.parent_span_id, parent.span.span_id, f"{child.name} under {parent.name}")

        self.assertEqual(spans[0].attributes["scaler.task.function"], "traced_work")
        self.assertEqual(spans[0].attributes["scaler.task.state"], "success")

    @unittest.skipIf(sys.platform == "win32", WINDOWS_STOP_LOSES_TELEMETRY)
    def test_a_nested_clients_spans_carry_its_own_id_inside_the_parent_task(self) -> None:
        """A nested client's task spans carry the nested client's ID, in the parent task's trace under its execute."""
        with Client(address=self.cluster.get_address()) as client:
            nested_client_id = client.submit(nested_submit, self.cluster.get_address()).result()
            client_id = client.identity.decode()

        wait_for(lambda: len(self.receiver.spans_named("scaler.processor.execute")) == 2, "both execute spans")
        wait_for(lambda: bool(self.receiver.spans_named("user.work")), "the nested task's user span")
        wait_for(lambda: len(self.receiver.spans_named("scaler.scheduler.task")) == 2, "both scheduler task spans")

        execute_spans = self.receiver.spans_named("scaler.processor.execute")
        executes = {span.attributes["scaler.client.id"]: span for span in execute_spans}
        self.assertEqual(set(executes), {client_id, nested_client_id})
        parent_execute, nested_execute = executes[client_id], executes[nested_client_id]

        (user_work,) = self.receiver.spans_named("user.work")
        self.assertEqual(user_work.attributes.get("scaler.client.id"), nested_client_id)
        self.assertEqual(user_work.span.parent_span_id, nested_execute.span.span_id)
        self.assertEqual(nested_execute.span.trace_id, parent_execute.span.trace_id)

        wait_for(lambda: bool(self.receiver.spans_named("scaler.client.task")), "the nested client's task span")
        (nested_client_task,) = self.receiver.spans_named("scaler.client.task")
        self.assertEqual(nested_client_task.span.parent_span_id, parent_execute.span.span_id)

        # the client's span lasts until the outcome reaches the client, past the scheduler's span under it
        (nested_scheduler_task,) = [
            span
            for span in self.receiver.spans_named("scaler.scheduler.task")
            if span.attributes["scaler.client.id"] == nested_client_id
        ]
        self.assertEqual(nested_scheduler_task.span.parent_span_id, nested_client_task.span.span_id)
        client_task_end = nested_client_task.span.end_time_unix_nano
        self.assertGreaterEqual(client_task_end, nested_scheduler_task.span.end_time_unix_nano)

    def test_client_baggage_reaches_every_span_with_block_baggage_over_client_baggage(self) -> None:
        """A client's baggage reaches every span of its tasks; a baggage() block adds to and overrides it."""
        with Client(address=self.cluster.get_address(), baggage={"team": "rates", "job": "backtest-42"}) as client:
            self.assertEqual(client.submit(traced_work, 1).result(), 2)
            with client.baggage(job="rerun", stage="aggregate"):
                self.assertEqual(client.submit(traced_work, 2).result(), 3)
            self.assertEqual(client.submit(traced_work, 3).result(), 4)

        span_names = ["scaler.scheduler.task", "scaler.worker.task", "scaler.processor.execute", "user.work"]
        wait_for(lambda: all(len(self.receiver.spans_named(name)) == 3 for name in span_names), "3 tasks' spans")

        expected = [("rates", "backtest-42", None), ("rates", "rerun", "aggregate"), ("rates", "backtest-42", None)]
        for name in span_names:
            span_baggage = sorted(
                (span.attributes.get("team"), span.attributes.get("job"), span.attributes.get("stage"))
                for span in self.receiver.spans_named(name)
            )
            self.assertEqual(span_baggage, sorted(expected, key=str), name)

    def test_baggage_keys_under_the_scaler_prefix_are_refused(self) -> None:
        """Baggage may not spoof one of Scaler's own attributes, on the client or in a block."""
        with self.assertRaises(ValueError):
            Client(address=self.cluster.get_address(), baggage={"scaler.client.id": "spoofed"})

        with Client(address=self.cluster.get_address()) as client:
            with self.assertRaises(ValueError):
                with client.baggage(**{"scaler.task.id": "spoofed"}):
                    pass

    def test_queue_waits_are_spans_under_the_scheduler_and_worker_spans(self) -> None:
        """Each wait for a worker or a processor is a queued span that ends before the next stage starts."""
        with Client(address=self.cluster.get_address()) as client:
            self.assertEqual(client.submit(traced_work, 1).result(), 2)

        span_names = [
            "scaler.scheduler.task",
            "scaler.scheduler.queued",
            "scaler.worker.task",
            "scaler.worker.queued",
            "scaler.processor.execute",
        ]
        wait_for(lambda: all(self.receiver.spans_named(name) for name in span_names), f"spans {span_names}")
        scheduler_task, scheduler_queued, worker_task, worker_queued, execute = [
            self.receiver.spans_named(name)[0].span for name in span_names
        ]

        self.assertEqual(scheduler_queued.parent_span_id, scheduler_task.span_id)
        self.assertEqual(worker_queued.parent_span_id, worker_task.span_id)
        self.assertLessEqual(scheduler_queued.end_time_unix_nano, worker_task.start_time_unix_nano)
        self.assertLessEqual(worker_queued.end_time_unix_nano, execute.start_time_unix_nano)

    def test_the_worker_logs_a_processor_death_in_the_trace_of_the_task_it_ran(self) -> None:
        """The record of a processor dying with a task carries that task's trace, so the trace shows why it failed."""
        with Client(address=self.cluster.get_address()) as client:
            with self.assertRaises(Exception):
                client.submit(kill_own_processor).result()

        def death_records() -> List[ReceivedLog]:
            return [
                log for log in self.receiver.logs if "] died: " in str(log.body) and log.service_name == "scaler-worker"
            ]

        wait_for(lambda: bool(death_records()), "the worker's processor death record")
        wait_for(lambda: bool(self.receiver.spans_named("scaler.worker.task")), "the worker task span")

        (worker_task,) = self.receiver.spans_named("scaler.worker.task")
        (death,) = death_records()
        self.assertEqual(death.record.trace_id, worker_task.span.trace_id)
        self.assertEqual(death.record.span_id, worker_task.span.span_id)

    def test_failed_task_spans_record_the_error(self) -> None:
        """A task that raises ends its processor and scheduler spans with an error status."""
        with Client(address=self.cluster.get_address()) as client:
            with self.assertRaises(ValueError):
                client.submit(failing_work).result()

        wait_for(lambda: bool(self.receiver.spans_named("scaler.scheduler.task")), "scheduler task span")
        wait_for(lambda: bool(self.receiver.spans_named("scaler.processor.execute")), "processor execute span")

        execute = self.receiver.spans_named("scaler.processor.execute")[0]
        self.assertEqual(execute.span.status.code, execute.span.status.STATUS_CODE_ERROR)
        self.assertEqual([event.name for event in execute.span.events], ["exception"])

        scheduler_task = self.receiver.spans_named("scaler.scheduler.task")[0]
        self.assertEqual(scheduler_task.span.status.code, scheduler_task.span.status.STATUS_CODE_ERROR)
        self.assertEqual(scheduler_task.attributes["scaler.task.state"], "failed")

    def test_a_unit_create_is_its_own_trace_linked_to_the_scaling_decision(self) -> None:
        """The manager creates on its own schedule, so its create links to the decision and parents the worker start."""
        span_names = ["scaler.scheduler.scaling_decision", "scaler.worker_manager.create_unit", "scaler.worker.start"]
        wait_for(lambda: all(self.receiver.spans_named(name) for name in span_names), f"spans {span_names}")

        decision, create_unit, start = [self.receiver.spans_named(name)[0] for name in span_names]
        self.assertEqual(decision.service_name, "scaler-scheduler")
        self.assertEqual(create_unit.service_name, "scaler-worker-manager")
        self.assertEqual(start.service_name, "scaler-worker")

        self.assertEqual(create_unit.span.parent_span_id, b"")
        self.assertEqual(
            [(link.trace_id, link.span_id) for link in create_unit.span.links],
            [(decision.span.trace_id, decision.span.span_id)],
        )
        self.assertEqual(start.span.parent_span_id, create_unit.span.span_id)
        self.assertEqual(start.span.status.code, start.span.status.STATUS_CODE_OK)

        # create_unit lasts until the unit reports, past the worker process starting, where its start span begins
        self.assertLessEqual(create_unit.span.start_time_unix_nano, start.span.start_time_unix_nano)
        self.assertGreater(create_unit.span.end_time_unix_nano, start.span.start_time_unix_nano)
        self.assertEqual(decision.attributes["scaler.worker_manager.desired_task_concurrency"], 1)


def start_native_worker_manager(
    combo: SchedulerClusterCombo,
    worker_manager_id: str,
    otlp_endpoint: Optional[str] = None,
    telemetry_relay: bool = True,
) -> multiprocessing.process.BaseProcess:
    """A native worker manager for one worker, in its own process, with the environment the caller set."""
    manager = NativeWorkerManager(
        NativeWorkerManagerConfig(
            worker_manager_config=WorkerManagerConfig(
                scheduler_address=AddressConfig.from_string(combo.get_address()),
                worker_manager_id=WorkerManagerID.from_string(worker_manager_id),
                max_task_concurrency=1,
                otlp_endpoint=otlp_endpoint,
            ),
            worker_config=WorkerConfig(heartbeat_interval_seconds=1, telemetry_relay=telemetry_relay),
        )
    )
    process = multiprocessing.get_context("spawn").Process(target=_run_native_worker_manager, args=(manager,))
    process.start()
    return process


def relayed_span_names(batches: List[TelemetryBatch]) -> Set[str]:
    names: Set[str] = set()
    for batch in batches:
        if TelemetryBatch.Signal(batch.signal) != TelemetryBatch.Signal.traces:
            continue
        for resource_spans in ExportTraceServiceRequest.FromString(bytes(batch.payload)).resource_spans:
            for scope_spans in resource_spans.scope_spans:
                names.update(span.name for span in scope_spans.spans)
    return names


def stop(process: multiprocessing.process.BaseProcess) -> None:
    process.terminate()
    process.join()


class TestTelemetryRelay(unittest.TestCase):
    """Only the scheduler has an endpoint: a worker manager and its workers relay to it by default."""

    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.receiver = OTLPReceiver()
        self.receiver.start()
        self.addCleanup(self.receiver.stop)

        environment = mock.patch.dict(os.environ, FAST_EXPORT_ENVIRONMENT)
        environment.start()
        self.addCleanup(environment.stop)

        # the scheduler takes the endpoint from the environment it is spawned with; the managers start without it
        with mock.patch.dict(os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": self.receiver.endpoint}):
            self.cluster = SchedulerClusterCombo(n_workers=0)
        self.addCleanup(self.cluster.shutdown)
        os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)

    def test_a_manager_and_its_workers_relay_through_the_scheduler_by_default(self) -> None:
        """Manager, worker, and processor spans arrive from the scheduler's forwarder, still in the task trace."""
        manager = start_native_worker_manager(self.cluster, "relay-test")
        self.addCleanup(stop, manager)

        with Client(address=self.cluster.get_address()) as client:
            self.assertEqual(client.submit(traced_work, 1).result(), 2)

        span_names = [
            "scaler.scheduler.task",
            "scaler.worker.task",
            "scaler.processor.execute",
            "user.work",
            "scaler.worker_manager.create_unit",
        ]
        wait_for(lambda: all(self.receiver.spans_named(name) for name in span_names), f"spans {span_names}")

        scheduler_task, worker_task, execute, user_work, create_unit = [
            self.receiver.spans_named(name)[0] for name in span_names
        ]
        self.assertNotIn("urllib", scheduler_task.user_agent)
        for relayed in (worker_task, execute, user_work, create_unit):
            self.assertIn("urllib", relayed.user_agent, relayed.name)

        self.assertEqual(create_unit.service_name, "scaler-worker-manager")
        self.assertEqual(worker_task.span.parent_span_id, scheduler_task.span.span_id)
        self.assertEqual(user_work.span.parent_span_id, execute.span.span_id)

    def test_a_manager_with_its_own_endpoint_exports_what_its_workers_relay(self) -> None:
        """The workers relay to their manager, which exports to its endpoint: none of it passes the scheduler."""
        manager_receiver = OTLPReceiver()
        manager_receiver.start()
        self.addCleanup(manager_receiver.stop)
        manager = start_native_worker_manager(self.cluster, "relay-test", otlp_endpoint=manager_receiver.endpoint)
        self.addCleanup(stop, manager)

        with Client(address=self.cluster.get_address()) as client:
            self.assertEqual(client.submit(traced_work, 1).result(), 2)

        wait_for(lambda: bool(manager_receiver.spans_named("user.work")), "the task's user span at the manager's")
        wait_for(lambda: bool(self.receiver.spans_named("scaler.scheduler.task")), "the scheduler's own span")
        wait_for(lambda: bool(manager_receiver.spans_named("scaler.worker.task")), "the worker's span at the manager's")
        self.assertFalse(self.receiver.spans_named("scaler.worker.task"))
        self.assertFalse(self.receiver.spans_named("scaler.worker_manager.create_unit"))

    def test_relay_off_exports_nothing_from_a_manager_without_an_endpoint(self) -> None:
        manager = start_native_worker_manager(self.cluster, "relay-test", telemetry_relay=False)
        self.addCleanup(stop, manager)

        with Client(address=self.cluster.get_address()) as client:
            self.assertEqual(client.submit(traced_work, 1).result(), 2)

        wait_for(lambda: bool(self.receiver.spans_named("scaler.scheduler.task")), "the scheduler's own span")
        time.sleep(RELAY_SETTLE_SECONDS)  # long enough for relayed spans to arrive, had there been any
        self.assertFalse(self.receiver.spans_named("scaler.worker.task"))
        self.assertFalse(self.receiver.spans_named("scaler.worker_manager.create_unit"))

    @unittest.skipIf(sys.platform == "win32", WINDOWS_STOP_LOSES_TELEMETRY)
    def test_relayed_spans_still_buffered_when_the_manager_stops_reach_the_collector(self) -> None:
        """Worker and processor spans held in the SDK's batch pass up through the manager as it stops its workers."""
        # the default 5s batch delay holds the worker spans in its SDK until the worker exits
        with mock.patch.dict(os.environ, {"OTEL_BSP_SCHEDULE_DELAY": "5000"}):
            manager = start_native_worker_manager(self.cluster, "relay-test")
        try:
            with Client(address=self.cluster.get_address()) as client:
                client.map(pow, [2] * TASK_COUNT, range(TASK_COUNT))
        finally:
            stop(manager)

        wait_for(
            lambda: len(self.receiver.spans_named("scaler.worker.task")) >= TASK_COUNT,
            f"{TASK_COUNT} worker task spans",
        )
        wait_for(
            lambda: len(self.receiver.spans_named("scaler.processor.execute")) >= TASK_COUNT,
            f"{TASK_COUNT} processor execute spans",
        )

    def test_a_scheduler_that_stops_holding_a_task_ends_its_task_span_as_an_error(self) -> None:
        client = Client(address=self.cluster.get_address())
        try:
            client.submit(pow, 2, 3)  # no worker connects, so the task is still queued when the scheduler stops
            wait_for(lambda: bool(self.receiver.logs_with_event("scaler.client.connected")), "the client to connect")
            self.cluster.shutdown()
        finally:
            client.disconnect()

        wait_for(lambda: bool(self.receiver.spans_named("scaler.scheduler.task")), "the scheduler task span")
        (scheduler_task,) = self.receiver.spans_named("scaler.scheduler.task")
        self.assertEqual(scheduler_task.span.status.code, Status.STATUS_CODE_ERROR)
        self.assertEqual(scheduler_task.span.events[-1].name, "scheduler_exited")
        wait_for(lambda: bool(self.receiver.spans_named("scaler.scheduler.queued")), "the scheduler queued span")


class TestConfiguredEndpoints(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.manager_receiver = OTLPReceiver()
        self.manager_receiver.start()
        self.addCleanup(self.manager_receiver.stop)
        self.worker_receiver = OTLPReceiver()
        self.worker_receiver.start()
        self.addCleanup(self.worker_receiver.stop)

    def test_a_manager_and_its_workers_export_to_their_configured_endpoints(self) -> None:
        """otlp_endpoint and advertised_otlp_endpoint route a manager and its workers apart, with no OTEL_* variable."""
        environment = mock.patch.dict(os.environ, FAST_EXPORT_ENVIRONMENT)
        environment.start()
        self.addCleanup(environment.stop)
        os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)

        combo = SchedulerClusterCombo(n_workers=0)
        self.addCleanup(combo.shutdown)
        manager = NativeWorkerManager(
            NativeWorkerManagerConfig(
                worker_manager_config=WorkerManagerConfig(
                    scheduler_address=AddressConfig.from_string(combo.get_address()),
                    worker_manager_id=WorkerManagerID.from_string("endpoint-test"),
                    max_task_concurrency=1,
                    otlp_endpoint=self.manager_receiver.endpoint,
                ),
                worker_config=WorkerConfig(
                    heartbeat_interval_seconds=1, advertised_otlp_endpoint=self.worker_receiver.endpoint
                ),
            )
        )
        manager_process = multiprocessing.get_context("spawn").Process(
            target=_run_native_worker_manager, args=(manager,)
        )
        manager_process.start()
        self.addCleanup(manager_process.join)
        self.addCleanup(manager_process.terminate)

        with Client(address=combo.get_address()) as client:
            self.assertEqual(client.submit(traced_work, 1).result(), 2)

        wait_for(lambda: bool(self.manager_receiver.spans_named("scaler.worker_manager.create_unit")), "create_unit")
        wait_for(lambda: bool(self.worker_receiver.spans_named("user.work")), "the task's user span")
        wait_for(lambda: bool(self.worker_receiver.spans_named("scaler.worker.task")), "the worker's task span")

        worker_spans = self.worker_receiver.spans_named("scaler.worker.task")
        self.assertEqual({span.service_name for span in worker_spans}, {"scaler-worker"})
        self.assertFalse(self.worker_receiver.spans_named("scaler.worker_manager.create_unit"))
        self.assertFalse(self.manager_receiver.spans_named("scaler.worker.task"))


class TestObjectStorageTelemetryRelay(unittest.TestCase):
    """Only the scheduler has an endpoint: it pulls the object storage server's telemetry and forwards it."""

    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.receiver = OTLPReceiver()
        self.receiver.start()
        self.addCleanup(self.receiver.stop)

        environment = mock.patch.dict(
            os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": self.receiver.endpoint, **FAST_EXPORT_ENVIRONMENT}
        )
        environment.start()
        self.addCleanup(environment.stop)

        # spawn copies the environment at start: the object storage server starts without the scheduler's endpoint
        start_object_storage = ObjectStorageServerProcess.start

        def start_without_endpoint(process: ObjectStorageServerProcess) -> None:
            with mock.patch.dict(os.environ):
                os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT")
                start_object_storage(process)

        with mock.patch.object(ObjectStorageServerProcess, "start", start_without_endpoint):
            self.cluster = SchedulerClusterCombo(n_workers=1)
        self.addCleanup(self.cluster.shutdown)

    def test_the_scheduler_forwards_the_object_storage_servers_telemetry(self) -> None:
        with Client(address=self.cluster.get_address()) as client:
            self.assertEqual(client.submit(len, b"x" * OBJECT_BYTES).result(), OBJECT_BYTES)

        assert_object_storage_telemetry(self, self.receiver, relayed=True)


class TestTelemetryOfAUnit(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.receiver = OTLPReceiver()
        self.receiver.start()
        self.addCleanup(self.receiver.stop)

    async def test_a_units_create_unit_links_to_the_create_unit_that_started_it(self) -> None:
        """A unit started with its parent's TRACEPARENT links its create_unit to it, and nests its worker's start."""
        traceparent = f"00-{PARENT_CREATE_UNIT_TRACE_ID:032x}-{PARENT_CREATE_UNIT_SPAN_ID:016x}-01"
        unit_environment = {
            "OTEL_EXPORTER_OTLP_ENDPOINT": self.receiver.endpoint,
            "TRACEPARENT": traceparent,
            **FAST_EXPORT_ENVIRONMENT,
        }

        combo = SchedulerClusterCombo(n_workers=0)
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await parent.bind()  # the child dials the address the parent bound
        parent.task_concurrency = 1
        parent_task = asyncio.ensure_future(parent.run())
        # started like a unit's manager: bootstrap_process installs the SDK from the environment, then the manager runs
        child_manager = NativeWorkerManager(
            NativeWorkerManagerConfig(
                worker_manager_config=WorkerManagerConfig(
                    scheduler_address=AddressConfig.from_string(combo.get_address()),
                    worker_manager_id=WorkerManagerID.from_string("unit-telemetry-test"),
                    max_task_concurrency=1,
                ),
                worker_config=WorkerConfig(heartbeat_interval_seconds=1),
                parent_address=parent.address,
                unit_id=UNIT_ID,
            )
        )
        child_process = multiprocessing.get_context("spawn").Process(
            target=_run_native_worker_manager, args=(child_manager,)
        )
        try:
            with mock.patch.dict(os.environ, unit_environment):
                child_process.start()  # spawn copies the environment at start

            span_names = ["scaler.worker_manager.create_unit", "scaler.worker.start"]
            deadline = time.monotonic() + TELEMETRY_TIMEOUT_SECONDS
            while not all(self.receiver.spans_named(name) for name in span_names):
                self.assertLess(time.monotonic(), deadline, f"timed out waiting for spans {span_names}")
                await asyncio.sleep(POLL_SECONDS)
        finally:
            if child_process.is_alive():
                child_process.terminate()
                child_process.join()
            parent_task.cancel()
            parent.destroy()
            combo.shutdown()

        create_unit = self.receiver.spans_named("scaler.worker_manager.create_unit")[0].span
        start = self.receiver.spans_named("scaler.worker.start")[0].span
        self.assertEqual(create_unit.parent_span_id, b"")
        self.assertEqual(
            [(int.from_bytes(link.trace_id, "big"), int.from_bytes(link.span_id, "big")) for link in create_unit.links],
            [(PARENT_CREATE_UNIT_TRACE_ID, PARENT_CREATE_UNIT_SPAN_ID)],
        )
        self.assertEqual(start.parent_span_id, create_unit.span_id)

    async def test_a_units_manager_without_an_endpoint_relays_to_its_parent(self) -> None:
        """A unit's manager relays its spans to the parent manager that forwards, instead of exporting them."""
        combo = SchedulerClusterCombo(n_workers=0)
        parent = _FakeParent(AddressConfig(SocketType.tcp, "127.0.0.1", OS_PICKED_PORT))
        await parent.bind()
        parent.task_concurrency = 1
        parent.forwards_telemetry = True
        parent_task = asyncio.ensure_future(parent.run())
        child_manager = NativeWorkerManager(
            NativeWorkerManagerConfig(
                worker_manager_config=WorkerManagerConfig(
                    scheduler_address=AddressConfig.from_string(combo.get_address()),
                    worker_manager_id=WorkerManagerID.from_string("unit-relay-test"),
                    max_task_concurrency=1,
                ),
                worker_config=WorkerConfig(heartbeat_interval_seconds=1),
                parent_address=parent.address,
                unit_id=UNIT_ID,
            )
        )
        child_process = multiprocessing.get_context("spawn").Process(
            target=_run_native_worker_manager, args=(child_manager,)
        )
        try:
            with mock.patch.dict(os.environ, FAST_EXPORT_ENVIRONMENT):
                os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)
                child_process.start()

            deadline = time.monotonic() + TELEMETRY_TIMEOUT_SECONDS
            while "scaler.worker_manager.create_unit" not in relayed_span_names(parent.relayed):
                self.assertLess(time.monotonic(), deadline, "timed out waiting for the relayed create_unit span")
                await asyncio.sleep(POLL_SECONDS)
        finally:
            if child_process.is_alive():
                child_process.terminate()
                child_process.join()
            parent_task.cancel()
            parent.destroy()
            combo.shutdown()

        self.assertFalse(self.receiver.spans_named("scaler.worker_manager.create_unit"), "exported, not relayed")
