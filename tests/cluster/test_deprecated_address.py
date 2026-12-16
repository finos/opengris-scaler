import unittest

from typing_extensions import override

from scaler import Client, SchedulerClusterCombo
from scaler.utility.logging.utility import setup_logger
from tests.utility.utility import logging_test_name


class TestDeprecatedAddress(unittest.TestCase):
    @override
    def setUp(self) -> None:
        setup_logger()
        logging_test_name(self)

    def test_the_deprecated_address_names_still_work_and_warn(self) -> None:
        """address= on the combo and the client, and get_address(), still work and each raise a DeprecationWarning."""
        with self.assertWarns(DeprecationWarning):
            combo = SchedulerClusterCombo(n_workers=1, address="tcp://127.0.0.1:0")
        self.addCleanup(combo.shutdown)

        with self.assertWarns(DeprecationWarning):
            self.assertEqual(combo.get_address(), combo.scheduler_address)

        with self.assertWarns(DeprecationWarning):
            client = Client(address=combo.scheduler_address)
        with client:
            self.assertEqual(client.submit(round, 3.14).result(), 3)

    def test_both_names_are_refused(self) -> None:
        """Passing scheduler_address and its deprecated name address together raises before anything starts."""
        with self.assertRaises(TypeError):
            SchedulerClusterCombo(n_workers=1, scheduler_address="tcp://127.0.0.1:0", address="tcp://127.0.0.1:0")
        with self.assertRaises(TypeError):
            Client(scheduler_address="tcp://127.0.0.1:1", address="tcp://127.0.0.1:1")
