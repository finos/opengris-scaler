import unittest

from scaler.protocol.capnp import (
    StateTask,
    StateWorker,
    Task,
    TaskState,
    WorkerHeartbeat,
    WorkerManagerCommand,
    WorkerManagerHeartbeat,
)


class TestCapabilitiesWireRoundTrip(unittest.TestCase):
    def test_capabilities_survive_wire_round_trip(self) -> None:
        empty_names: list[str] = []
        for message_type in (StateWorker, WorkerHeartbeat, WorkerManagerHeartbeat):
            for names in (empty_names, ["linux", "gpu", "café"]):
                with self.subTest(message=message_type, names=names):
                    sent = message_type(capabilities=names)
                    self.assertEqual(message_type.from_bytes(sent.to_bytes()).capabilities, names)

    def test_concurrency_request_capabilities(self) -> None:
        names = ["gpu", "linux"]
        request = WorkerManagerCommand.DesiredTaskConcurrencyRequest(taskConcurrency=1, capabilities=names)
        sent = WorkerManagerCommand(setDesiredTaskConcurrencyRequests=[request])
        received = WorkerManagerCommand.from_bytes(sent.to_bytes())
        self.assertEqual(received.setDesiredTaskConcurrencyRequests[0].capabilities, names)

    def test_capabilities_forwarded_from_task_to_state_task(self) -> None:
        original = ["linux", "gpu"]
        task = Task.from_bytes(
            Task(
                taskId=b"t" * 32,
                source=b"src1",
                metadata=b"",
                funcObjectId=b"f" * 32,
                functionArgs=[],
                capabilities=original,
            ).to_bytes()
        )

        forwarded = StateTask.from_bytes(
            StateTask(
                taskId=task.taskId,
                functionName=b"fn",
                state=TaskState.running,
                worker=b"w",
                capabilities=task.capabilities,
                metadata=b"",
            ).to_bytes()
        )

        self.assertEqual(forwarded.capabilities, original)


if __name__ == "__main__":
    unittest.main()
