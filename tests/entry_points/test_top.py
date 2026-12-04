import sys
import unittest
from unittest.mock import MagicMock

from scaler.io.utility import deserialize, serialize
from scaler.protocol.capnp import (
    BinderStatus,
    ClientManagerStatus,
    ObjectManagerStatus,
    Resource,
    ScalingManagerStatus,
    StateScheduler,
    TaskManagerStatus,
    WorkerManagerStatus,
    WorkerStatus,
)


def _status_with_one_worker() -> StateScheduler:
    status = StateScheduler(
        binder=BinderStatus(received=[], sent=[]),
        scheduler=Resource(cpu=0, rss=0),
        rssFree=0,
        clientManager=ClientManagerStatus(clients=[]),
        objectManager=ObjectManagerStatus(numberOfObjects=0),
        taskManager=TaskManagerStatus(stateToCount=[]),
        workerManager=WorkerManagerStatus(
            workers=[WorkerStatus(workerId=b"worker", agent=Resource(cpu=0, rss=0), processorStatuses=[])]
        ),
        scalingManager=ScalingManagerStatus(managedWorkers=[], workerManagerDetails=[]),
    )
    message = deserialize(serialize(status))
    assert isinstance(message, StateScheduler)
    return message


@unittest.skipIf(sys.platform == "win32", "Python has no curses module on Windows")
class TestSortShortcuts(unittest.TestCase):
    def test_every_shortcut_sorts_by_a_column_of_the_worker_table(self) -> None:
        from scaler.entry_points.top import SORT_BY_OPTIONS, show_status

        status = _status_with_one_worker()
        for key, column in SORT_BY_OPTIONS.items():
            with self.subTest(shortcut=chr(key)):
                screen = MagicMock()
                screen.getch.return_value = key
                show_status(status, screen)

                printed = [call.args[2].strip() for call in screen.addstr.call_args_list]
                self.assertIn(f"[{column}]", printed)


if __name__ == "__main__":
    unittest.main()
