import operator
import unittest

from scaler.protocol.capnp import Resource, Task, WorkerHeartbeat, WorkerState
from scaler.scheduler.policies.scaling.utility import build_cluster_state
from scaler.scheduler.types import WorkerManagerInfo
from scaler.utility.identifiers import ClientID, ObjectID, TaskID, WorkerID, WorkerManagerID


class TestBuildClusterState(unittest.TestCase):
    """Unit tests for build_cluster_state."""

    def test_empty_state(self) -> None:
        """Empty inputs yield zero counts, empty mappings, and the original manager records."""
        manager_id = WorkerManagerID(b"mgr")
        managers = {manager_id: _create_worker_manager_info(manager_id)}

        state = build_cluster_state({}, {}, managers)

        self.assertEqual(state.n_tasks, 0)
        self.assertEqual(state.n_workers, 0)
        self.assertEqual(state.n_draining_workers, 0)
        self.assertEqual(state.n_tasks_by_capset, {})
        self.assertIs(state.managers[manager_id], managers[manager_id])

    def test_tasks_without_capabilities_land_in_empty_capset(self) -> None:
        """Tasks with no capabilities are grouped under the empty frozenset."""
        tasks = {TaskID.generate_task_id(): _create_mock_task([]) for _ in range(3)}

        state = build_cluster_state(tasks, {}, {})

        self.assertEqual(state.n_tasks, 3)
        self.assertEqual(state.n_tasks_by_capset, {frozenset(): 3})

    def test_tasks_group_by_capability_set(self) -> None:
        """Wire order does not split a group, but a strict subset forms a separate group."""
        tasks = [_create_mock_task(["gpu", "linux"]), _create_mock_task(["linux", "gpu"]), _create_mock_task(["gpu"])]

        state = build_cluster_state({task.taskId: task for task in tasks}, {}, {})

        self.assertEqual(state.n_tasks, 3)
        self.assertEqual(state.n_tasks_by_capset, {frozenset({"gpu", "linux"}): 2, frozenset({"gpu"}): 1})

    def test_summary_mappings_reject_policy_mutation(self) -> None:
        """Task counts and manager lookups reject mutation."""
        task = _create_mock_task(["gpu"])
        capset = frozenset({"gpu"})
        state = build_cluster_state({task.taskId: task}, {}, {})

        with self.subTest(surface="task counts"):
            self.assertRaises(TypeError, operator.setitem, state.n_tasks_by_capset, capset, 0)
        with self.subTest(surface="managers"):
            with self.assertRaises(AttributeError):
                getattr(state.managers, "clear")()

    def test_n_workers_counted_from_workers(self) -> None:
        """n_workers is the number of workers passed in."""
        workers = {WorkerID(f"w{i}".encode()): _create_mock_worker_heartbeat() for i in range(4)}

        state = build_cluster_state({}, workers, {})

        self.assertEqual(state.n_workers, 4)
        self.assertEqual(state.n_draining_workers, 0)

    def test_n_draining_workers_counted_from_workers(self) -> None:
        """Draining workers stay in n_workers and are counted in n_draining_workers."""
        workers = {WorkerID(f"w{i}".encode()): _create_mock_worker_heartbeat(draining=i == 0) for i in range(4)}

        state = build_cluster_state({}, workers, {})

        self.assertEqual(state.n_workers, 4)
        self.assertEqual(state.n_draining_workers, 1)

    def test_manager_view_preserves_records_and_shares_backing_lookup(self) -> None:
        """Manager records are passed through unchanged.."""
        manager_id = WorkerManagerID(b"mgr")
        managers = {manager_id: _create_worker_manager_info(manager_id, worker_count=7)}

        state = build_cluster_state({}, {}, managers)

        self.assertIs(state.managers[manager_id], managers[manager_id])
        self.assertEqual(state.managers[manager_id].worker_count, 7)

        other_id = WorkerManagerID(b"other")
        managers[other_id] = _create_worker_manager_info(other_id)
        self.assertIs(state.managers[other_id], managers[other_id])
        del managers[manager_id]
        self.assertNotIn(manager_id, state.managers)


def _create_mock_task(capabilities: list[str]) -> Task:
    client_id = ClientID.generate_client_id()
    return Task(
        taskId=TaskID.generate_task_id(),
        source=client_id,
        metadata=b"",
        funcObjectId=ObjectID.generate_object_id(client_id),
        functionArgs=[],
        capabilities=capabilities,
    )


def _create_worker_manager_info(
    worker_manager_id: WorkerManagerID, max_task_concurrency: int = 10, worker_count: int = 0
) -> WorkerManagerInfo:
    return WorkerManagerInfo(
        manager_id=worker_manager_id,
        max_task_concurrency=max_task_concurrency,
        worker_count=worker_count,
        capabilities=frozenset(),
    )


def _create_mock_worker_heartbeat(draining: bool = False) -> WorkerHeartbeat:
    return WorkerHeartbeat(
        agent=Resource(cpu=1, rss=1000000),
        rssFree=500000,
        queueSize=10,
        queuedTasks=0,
        latencyMicroseconds=100,
        taskLock=False,
        processors=[],
        capabilities=[],
        workerManagerID=WorkerManagerID(b"test"),
        state=WorkerState.draining if draining else WorkerState.active,
    )
