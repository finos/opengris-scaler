import unittest

import scaler

ERRORS_TO_CATCH = (
    "ClientQuitException",
    "DeserializeObjectError",
    "DisconnectedError",
    "MissingObjects",
    "ProcessorDiedError",
    "SchedulerError",
    "TaskExceptionNotSerializableError",
)


class TestPackage(unittest.TestCase):
    def test_every_exported_name_exists(self) -> None:
        """Every name of `scaler.__all__` resolves, also those that `scaler` loads on first use."""
        for name in scaler.__all__:
            with self.subTest(name=name):
                self.assertTrue(hasattr(scaler, name))

    def test_the_errors_to_catch_are_exported(self) -> None:
        """`scaler` exports every error that the errors page tells users to catch."""
        for name in ERRORS_TO_CATCH:
            with self.subTest(name=name):
                self.assertIn(name, scaler.__all__)


if __name__ == "__main__":
    unittest.main()
