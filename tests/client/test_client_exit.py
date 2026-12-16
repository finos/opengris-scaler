import subprocess
import sys
import unittest

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import logging_test_name

TIMEOUT_SECONDS = 60
TASK_SECONDS = 10 * TIMEOUT_SECONDS


class TestExitWithoutDisconnect(unittest.TestCase):
    """A script that does not call `disconnect()` ends, as it does with `concurrent.futures`."""

    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.combo = SchedulerClusterCombo(n_workers=1)
        self.addCleanup(self.combo.shutdown)

    def test_unfinished_tasks_are_canceled(self) -> None:
        for ending, exit_code in (("", 0), ("raise ValueError('the script fails')", 1)):
            with self.subTest(ending=ending):
                script = f"futures = [client.submit(time.sleep, {TASK_SECONDS}) for _ in range(2)]\n{ending}"
                self.assertEqual(self._run(script).returncode, exit_code)

                with Client(self.combo.scheduler_address) as client:
                    self.assertEqual(client.submit(abs, -1).result(timeout=TIMEOUT_SECONDS), 1)

    def test_a_thread_that_outlives_the_script_uses_the_client(self) -> None:
        """The interpreter waits for this thread before it disconnects the client, but it starts no other thread."""
        script = (
            "def use_client():\n"
            "    threading.main_thread().join()\n"
            "    print(client.map(abs, [-1, -2]))\n"
            "threading.Thread(target=use_client).start()\n"
        )
        process = self._run(script)
        self.assertEqual((process.returncode, process.stdout.strip()), (0, "[1, 2]"), process.stderr)

    def _run(self, script: str) -> "subprocess.CompletedProcess[str]":
        setup = (
            f"import threading, time\nfrom scaler import Client\nclient = Client({self.combo.scheduler_address!r})\n"
        )
        return subprocess.run(
            [sys.executable, "-c", setup + script], capture_output=True, text=True, timeout=TIMEOUT_SECONDS
        )


if __name__ == "__main__":
    unittest.main()
