import multiprocessing
import sys
import time
import unittest

from typing_extensions import override

from scaler.utility.logging.utility import setup_logger
from scaler.worker_manager.local_process import check_local_process_liveness
from scaler.worker_manager.mixins import UnitLiveness
from tests.utility.utility import logging_test_name

EXIT_SECONDS = 60
RUNNING_SECONDS = 60
CRASH_EXIT_CODE = 1


class TestLocalProcessLiveness(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    def __check_ended(self, process: multiprocessing.process.BaseProcess) -> UnitLiveness:
        process.join(EXIT_SECONDS)
        self.assertIsNotNone(process.exitcode, "the process must have ended")
        return check_local_process_liveness(process)

    def test_a_running_process_is_alive(self) -> None:
        process = multiprocessing.get_context("spawn").Process(target=time.sleep, args=(RUNNING_SECONDS,))
        process.start()
        try:
            self.assertEqual(check_local_process_liveness(process), UnitLiveness.alive)
        finally:
            process.kill()
            process.join()

    def test_an_exit_code_of_zero_is_a_clean_exit(self) -> None:
        """A worker that drained sends its disconnect notification, then exits 0."""
        process = multiprocessing.get_context("spawn").Process(target=int)
        process.start()
        self.assertEqual(self.__check_ended(process), UnitLiveness.exited)

    def test_a_killed_or_failed_process_died(self) -> None:
        killed = multiprocessing.get_context("spawn").Process(target=time.sleep, args=(RUNNING_SECONDS,))
        failed = multiprocessing.get_context("spawn").Process(target=sys.exit, args=(CRASH_EXIT_CODE,))
        killed.start()
        failed.start()
        try:
            killed.kill()
            self.assertEqual(self.__check_ended(killed), UnitLiveness.died)
            self.assertEqual(self.__check_ended(failed), UnitLiveness.died)
        finally:
            for process in (killed, failed):
                process.kill()
                process.join()
