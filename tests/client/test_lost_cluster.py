import signal
import socket
import subprocess
import sys
import time
import unittest

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.utility.exceptions import DisconnectedError
from scaler.utility.logging.utility import setup_logger
from scaler.utility.network_util import OS_PICKED_PORT
from tests.utility.utility import logging_test_name

CLIENT_TIMEOUT_SECONDS = 1
TEST_TIMEOUT_SECONDS = 20
MAX_RECONNECT_SECONDS = 70  # a connector tries for 51 s to connect again if its peer resets the connection


class TestNoScheduler(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        # a bound socket that never listens refuses every connection, and no other process can take its port
        refusing_socket = self.enterContext(socket.socket(socket.AddressFamily.AF_INET, socket.SocketKind.SOCK_STREAM))
        refusing_socket.bind(("127.0.0.1", OS_PICKED_PORT))
        self.address = f"tcp://127.0.0.1:{refusing_socket.getsockname()[1]}"

    def test_the_client_gives_up_after_its_timeout(self) -> None:
        start = time.monotonic()
        with self.assertRaisesRegex(DisconnectedError, f"cannot connect to scheduler {self.address}"):
            Client(self.address, timeout_seconds=CLIENT_TIMEOUT_SECONDS)

        self.assertLess(time.monotonic() - start, TEST_TIMEOUT_SECONDS)

    @unittest.skipIf(sys.platform == "win32", "a process cannot receive SIGINT alone on Windows")
    def test_ctrl_c_ends_a_client_that_is_still_connecting(self) -> None:
        script = (
            "import signal\n"
            "from scaler import Client\n"
            "signal.signal(signal.SIGINT, signal.default_int_handler)\n"  # a shell ignores it in background jobs
            "print('connecting', flush=True)\n"
            f"Client({self.address!r})\n"
        )
        with subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE, stderr=subprocess.PIPE) as client:
            assert client.stdout is not None
            client.stdout.readline()
            time.sleep(CLIENT_TIMEOUT_SECONDS)

            client.send_signal(signal.SIGINT)
            try:
                _, stderr = client.communicate(timeout=TEST_TIMEOUT_SECONDS)
            finally:
                client.kill()

        self.assertIn(b"KeyboardInterrupt", stderr)


@unittest.skipIf(
    sys.platform == "win32",
    "hangs on Windows: client teardown blocks forever waiting on a killed peer's socket "
    "shutdown; see https://github.com/finos/opengris-scaler/issues/912",
)
class TestLostObjectStorage(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

        self.combo = SchedulerClusterCombo(n_workers=0)
        self.addCleanup(self.combo.shutdown)

    def test_a_pending_future_and_later_calls_raise(self) -> None:
        with Client(self.combo.get_address()) as client:
            future = client.submit(round, 3.14)

            assert self.combo._object_storage is not None
            self.combo._object_storage.kill()

            with self.assertRaisesRegex(DisconnectedError, "lost the connection to object storage"):
                future.result(timeout=MAX_RECONNECT_SECONDS)

            with self.assertRaisesRegex(DisconnectedError, "lost the connection to object storage"):
                client.submit(round, 3.14)


if __name__ == "__main__":
    unittest.main()
