import asyncio
import unittest
from typing import Any, Dict, List, Optional, Tuple
from unittest import mock

from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import HistogramDataPoint, InMemoryMetricReader, NumberDataPoint
from typing_extensions import override

from scaler.protocol.capnp import (
    BinderStatus,
    ClientManagerStatus,
    ObjectManagerStatus,
    ProcessorStatus,
    Resource,
    ScalingManagerStatus,
    StateScheduler,
    TaskManagerStatus,
    UnitCounts,
    WorkerManagerStatus,
    WorkerState,
    WorkerStatus,
)
from scaler.scheduler.otel_metrics import EventLoopLagMonitor, SchedulerMetrics
from scaler.utility.otel.semantic_conventions import SCHEDULER_EVENT_LOOP_LAG_METRIC

# a short sample keeps the test fast; its oversleep is a few milliseconds on an idle loop
SAMPLE_SECONDS = 0.01

# a few milliseconds of lag must fall in a bucket at least this narrow for quantiles to mean anything
MAX_BUCKET_UPPER_BOUND_SECONDS = 0.1


def lag_data_point(reader: InMemoryMetricReader) -> HistogramDataPoint:
    metrics_data = reader.get_metrics_data()
    assert metrics_data is not None
    for resource_metrics in metrics_data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                if metric.name == SCHEDULER_EVENT_LOOP_LAG_METRIC:
                    data_point = metric.data.data_points[0]
                    assert isinstance(data_point, HistogramDataPoint)
                    return data_point
    raise AssertionError(f"no {SCHEDULER_EVENT_LOOP_LAG_METRIC} data point")


class TestEventLoopLagMonitor(unittest.TestCase):
    def test_millisecond_lag_lands_in_a_sub_second_bucket(self) -> None:
        """The lag histogram's buckets resolve milliseconds, so a few ms of lag does not share a bucket with 5 s."""
        reader = InMemoryMetricReader()
        provider = MeterProvider(metric_readers=[reader])
        self.addCleanup(provider.shutdown)

        with (
            mock.patch.object(metrics, "get_meter", provider.get_meter),
            mock.patch("scaler.scheduler.otel_metrics.EVENT_LOOP_LAG_SAMPLE_SECONDS", SAMPLE_SECONDS),
        ):
            monitor = EventLoopLagMonitor()
            asyncio.run(monitor.routine())

        data_point = lag_data_point(reader)
        bucket_i = next(count_i for count_i, count in enumerate(data_point.bucket_counts) if count)
        upper_bounds = list(data_point.explicit_bounds) + [float("inf")]
        self.assertLessEqual(upper_bounds[bucket_i], MAX_BUCKET_UPPER_BOUND_SECONDS)


WORKER_ID = "Worker|one"
HOSTNAME = "box-1"


def scheduler_state(
    workers: List[WorkerStatus], manager_details: Optional[List[ScalingManagerStatus.WorkerManagerDetail]] = None
) -> StateScheduler:
    """A status report as the scheduler builds it, with only the workers and worker managers set."""
    return StateScheduler(
        binder=BinderStatus(received=[], sent=[]),
        scheduler=Resource(cpu=0, rss=0),
        rssFree=0,
        clientManager=ClientManagerStatus(clients=[]),
        objectManager=ObjectManagerStatus(numberOfObjects=0),
        taskManager=TaskManagerStatus(stateToCount=[]),
        workerManager=WorkerManagerStatus(workers=workers),
        scalingManager=ScalingManagerStatus(managedWorkers=[], workerManagerDetails=manager_details or []),
    )


def worker_status(
    agent: Resource, processors: List[ProcessorStatus], worker_id: str = WORKER_ID, draining: bool = False
) -> WorkerStatus:
    return WorkerStatus(
        workerId=worker_id.encode(),
        agent=agent,
        rssFree=0,
        memLimit=0,
        free=0,
        sent=0,
        queued=0,
        suspended=0,
        lagMicroseconds=0,
        lastSeenSeconds=0,
        itl="",
        processorStatuses=processors,
        hostname=HOSTNAME,
        netSentBytes=0,
        netRecvBytes=0,
        state=WorkerState.draining if draining else WorkerState.active,
    )


def processor_status(pid: int, resource: Resource) -> ProcessorStatus:
    return ProcessorStatus(
        pid=pid, initialized=True, hasTask=True, suspended=False, resource=resource, currentTaskId=b"", taskAgeSeconds=0
    )


def gauge_points(reader: InMemoryMetricReader, name: str) -> Dict[Tuple[Tuple[str, Any], ...], float]:
    """Each data point of the gauge `name`, keyed by its sorted attributes."""
    points: Dict[Tuple[Tuple[str, Any], ...], float] = {}
    metrics_data = reader.get_metrics_data()
    assert metrics_data is not None
    for resource_metrics in metrics_data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                if metric.name == name:
                    for data_point in metric.data.data_points:
                        assert isinstance(data_point, NumberDataPoint) and data_point.attributes is not None
                        points[tuple(sorted(data_point.attributes.items()))] = data_point.value
    return points


class TestSchedulerMetrics(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self.reader = InMemoryMetricReader()
        provider = MeterProvider(metric_readers=[self.reader])
        self.addCleanup(provider.shutdown)
        patcher = mock.patch.object(metrics, "get_meter", provider.get_meter)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_each_worker_and_processor_reports_its_cpu_and_memory(self) -> None:
        """CPU is in cores, where the heartbeat's 250 is 25% of one core; memory is the RSS in bytes."""
        scheduler_metrics = SchedulerMetrics()
        processors = [
            processor_status(101, Resource(cpu=1000, rss=300_000_000)),
            processor_status(102, Resource(cpu=0, rss=200_000_000)),
        ]
        scheduler_metrics.record(scheduler_state([worker_status(Resource(cpu=250, rss=50_000_000), processors)]))

        worker_key = (("host.name", HOSTNAME), ("scaler.worker.id", WORKER_ID))
        self.assertEqual(gauge_points(self.reader, "scaler.worker.cpu.utilization"), {worker_key: 0.25})
        self.assertEqual(gauge_points(self.reader, "scaler.worker.memory.rss"), {worker_key: 50_000_000})

        def processor_key(pid: int) -> Tuple[Tuple[str, Any], ...]:
            return (("process.pid", pid), ("scaler.worker.id", WORKER_ID))

        self.assertEqual(
            gauge_points(self.reader, "scaler.processor.cpu.utilization"),
            {processor_key(101): 1.0, processor_key(102): 0.0},
        )
        self.assertEqual(
            gauge_points(self.reader, "scaler.processor.memory.rss"),
            {processor_key(101): 300_000_000, processor_key(102): 200_000_000},
        )

    def test_a_disconnected_worker_stops_reporting(self) -> None:
        scheduler_metrics = SchedulerMetrics()
        scheduler_metrics.record(scheduler_state([worker_status(Resource(cpu=10, rss=1), [])]))
        self.assertTrue(gauge_points(self.reader, "scaler.worker.memory.rss"))

        scheduler_metrics.record(scheduler_state([]))
        self.assertEqual(gauge_points(self.reader, "scaler.worker.memory.rss"), {})

    def test_workers_are_counted_serving_or_draining(self) -> None:
        """A draining worker takes no new task, so it is not counted with the workers that serve."""
        scheduler_metrics = SchedulerMetrics()
        workers = [
            worker_status(Resource(cpu=0, rss=0), [], worker_id="Worker|serving"),
            worker_status(Resource(cpu=0, rss=0), [], worker_id="Worker|draining", draining=True),
            worker_status(Resource(cpu=0, rss=0), [], worker_id="Worker|draining-too", draining=True),
        ]
        scheduler_metrics.record(scheduler_state(workers))

        self.assertEqual(
            gauge_points(self.reader, "scaler.scheduler.workers"),
            {(("state", "serving"),): 1, (("state", "draining"),): 2},
        )

    def test_each_worker_manager_reports_its_units_per_state(self) -> None:
        scheduler_metrics = SchedulerMetrics()
        detail = ScalingManagerStatus.WorkerManagerDetail(
            workerManagerID=b"wm-1",
            identity="",
            lastSeenSeconds=0,
            maxTaskConcurrency=0,
            capabilities="",
            units=UnitCounts(creating=5, pending=1, active=3, draining=2, abandoned=6, stopping=4),
        )
        scheduler_metrics.record(scheduler_state([], [detail]))

        def key(state: str) -> Tuple[Tuple[str, Any], ...]:
            return (("scaler.worker_manager.id", "wm-1"), ("state", state))

        self.assertEqual(
            gauge_points(self.reader, "scaler.worker_manager.units"),
            {
                key("creating"): 5,
                key("pending"): 1,
                key("active"): 3,
                key("draining"): 2,
                key("abandoned"): 6,
                key("stopping"): 4,
            },
        )
