import unittest
from typing import Any

from scaler.protocol.capnp import ScalingManagerStatus, StateTask, StateWorker, TaskCapability, TaskState, WorkerState
from scaler.protocol.helpers import capabilities_to_dict
from scaler.scheduler.controllers.worker_manager_utilities import build_scaling_manager_status
from scaler.utility.identifiers import WorkerID, WorkerManagerID


def _roundtrip_state_task(**kwargs: Any) -> StateTask:
    """Build a StateTask and return a deserialized copy (simulates ZMQ path)."""
    return StateTask.from_bytes(StateTask(**kwargs).to_bytes())


def _roundtrip_state_worker(**kwargs: Any) -> StateWorker:
    """Build a StateWorker and return a deserialized copy (simulates ZMQ path)."""
    return StateWorker.from_bytes(StateWorker(**kwargs).to_bytes())


class TestDeserializedEnumSetMembership(unittest.TestCase):
    """After Cap'n Proto round-trip, enum fields are real IntEnum members. Equality,
    hash, and set membership all behave the same as the in-process enum members."""

    def test_deserialized_task_state_equality(self) -> None:
        for ts in (TaskState.success, TaskState.running, TaskState.canceled, TaskState.failed):
            st = _roundtrip_state_task(state=ts, taskId=b"t1", functionName=b"fn", worker=b"w1")
            self.assertEqual(st.state, ts)

    def test_deserialized_task_state_in_set(self) -> None:
        completed = {TaskState.success, TaskState.canceled, TaskState.failed, TaskState.failedWorkerDied}
        st = _roundtrip_state_task(state=TaskState.success, taskId=b"t1", functionName=b"fn", worker=b"w1")
        self.assertIn(st.state, completed)

    def test_deserialized_task_state_any_pattern(self) -> None:
        completed = (
            TaskState.success,
            TaskState.canceled,
            TaskState.canceledNotFound,
            TaskState.failed,
            TaskState.failedWorkerDied,
        )

        for ts in completed:
            st = _roundtrip_state_task(state=ts, taskId=b"t1", functionName=b"fn", worker=b"w1")
            self.assertTrue(any(st.state == s for s in completed), f"{ts} should match via any()")

        non_completed = (TaskState.running, TaskState.inactive, TaskState.canceling, TaskState.balanceCanceling)
        for ts in non_completed:
            st = _roundtrip_state_task(state=ts, taskId=b"t1", functionName=b"fn", worker=b"w1")
            self.assertFalse(any(st.state == s for s in completed), f"{ts} should NOT match completed")

    def test_deserialized_worker_state_equality(self) -> None:
        for ws in (WorkerState.connected, WorkerState.disconnected):
            sw = _roundtrip_state_worker(state=ws, workerId=b"w1", capabilities=[])
            self.assertEqual(sw.state, ws)


class TestEnumNameCamelCase(unittest.TestCase):
    """Deserialized enum fields must expose `.name` returning camelCase strings that match
    the JS frontend expectations (the schema member names)."""

    def test_task_state_name(self) -> None:
        expected = {
            TaskState.success: "success",
            TaskState.running: "running",
            TaskState.inactive: "inactive",
            TaskState.canceling: "canceling",
            TaskState.balanceCanceling: "balanceCanceling",
            TaskState.canceled: "canceled",
            TaskState.canceledNotFound: "canceledNotFound",
            TaskState.failed: "failed",
            TaskState.failedWorkerDied: "failedWorkerDied",
        }
        for ts, expected_str in expected.items():
            st = _roundtrip_state_task(state=ts, taskId=b"t1", functionName=b"fn", worker=b"w1")
            self.assertEqual(st.state.name, expected_str)

    def test_worker_state_name(self) -> None:
        expected = {WorkerState.connected: "connected", WorkerState.disconnected: "disconnected"}
        for ws, expected_str in expected.items():
            sw = _roundtrip_state_worker(state=ws, workerId=b"w1", capabilities=[])
            self.assertEqual(sw.state.name, expected_str)


class TestCapabilitiesToDict(unittest.TestCase):
    """capabilities_to_dict must handle Cap'n Proto list-of-struct capabilities after round-trip."""

    def test_state_task_capabilities(self) -> None:
        caps = [TaskCapability(name="gpu", value=2), TaskCapability(name="cpu", value=8)]
        st = _roundtrip_state_task(
            state=TaskState.running, taskId=b"t1", functionName=b"fn", worker=b"w1", capabilities=caps
        )
        result = capabilities_to_dict(st.capabilities)
        self.assertEqual(result, {"gpu": 2, "cpu": 8})

    def test_state_worker_capabilities(self) -> None:
        caps = [TaskCapability(name="gpu", value=4)]
        sw = _roundtrip_state_worker(state=WorkerState.connected, workerId=b"w1", capabilities=caps)
        result = capabilities_to_dict(sw.capabilities)
        self.assertEqual(result, {"gpu": 4})

    def test_empty_capabilities(self) -> None:
        st = _roundtrip_state_task(
            state=TaskState.running, taskId=b"t1", functionName=b"fn", worker=b"w1", capabilities=[]
        )
        result = capabilities_to_dict(st.capabilities)
        self.assertEqual(result, {})


class TestScalingManagerStatusRoundTrip(unittest.TestCase):
    """build_scaling_manager_status must produce structs that survive serialization
    and expose data via attribute access (not dict access)."""

    def test_managed_workers_round_trip(self) -> None:
        managed = {
            WorkerManagerID(b"mgr_a"): [WorkerID(b"w1"), WorkerID(b"w2")],
            WorkerManagerID(b"mgr_b"): [WorkerID(b"w3")],
        }
        sms = ScalingManagerStatus.from_bytes(build_scaling_manager_status(managed).to_bytes())

        result = {}
        for pair in sms.managedWorkers:
            result[bytes(pair.workerManagerID)] = [bytes(w) for w in pair.workerIDs]

        self.assertEqual(result, managed)

    def test_worker_manager_details_round_trip(self) -> None:
        details = [
            {
                "worker_manager_id": WorkerManagerID(b"mgr_a"),
                "identity": "host1",
                "last_seen_seconds": 5,
                "max_task_concurrency": 4,
                "capabilities": "gpu",
                "pending_workers": 2,
            }
        ]
        sms = ScalingManagerStatus.from_bytes(
            build_scaling_manager_status({WorkerManagerID(b"mgr_a"): [WorkerID(b"w1")]}, details).to_bytes()
        )

        detail_list = list(sms.workerManagerDetails)
        self.assertEqual(len(detail_list), 1)

        d = detail_list[0]
        # Attribute access (not dict access) must work after round-trip
        self.assertEqual(bytes(d.workerManagerID), b"mgr_a")
        self.assertEqual(d.identity, "host1")
        self.assertEqual(d.lastSeenSeconds, 5)
        self.assertEqual(d.maxTaskConcurrency, 4)
        self.assertEqual(d.capabilities, "gpu")
        self.assertEqual(d.pendingWorkers, 2)

    def test_worker_manager_id_not_empty(self) -> None:
        """Worker manager ID must not be empty bytes after round-trip."""
        sms = ScalingManagerStatus.from_bytes(
            build_scaling_manager_status(
                {WorkerManagerID(b"local_a"): [WorkerID(b"w1")]},
                [
                    {
                        "worker_manager_id": WorkerManagerID(b"local_a"),
                        "identity": "id",
                        "last_seen_seconds": 1,
                        "max_task_concurrency": 2,
                        "capabilities": "",
                        "pending_workers": 0,
                    }
                ],
            ).to_bytes()
        )
        for d in sms.workerManagerDetails:
            self.assertTrue(bytes(d.workerManagerID), "workerManagerID should not be empty")
            self.assertEqual(bytes(d.workerManagerID), b"local_a")

    def test_empty_managed_workers(self) -> None:
        sms = ScalingManagerStatus.from_bytes(build_scaling_manager_status({}).to_bytes())
        self.assertEqual(len(list(sms.managedWorkers)), 0)
        self.assertEqual(len(list(sms.workerManagerDetails)), 0)
