import threading
import traceback
import unittest

from typing_extensions import override

from scaler.utility.exceptions import TaskExceptionNotSerializableError
from scaler.utility.serialization import deserialize_failure, serialize_failure


class TestSerializeFailure(unittest.TestCase):
    def test_picklable_exception_round_trips_unchanged(self) -> None:
        restored = deserialize_failure(serialize_failure(ValueError("boom")))
        self.assertIsInstance(restored, ValueError)
        self.assertEqual(str(restored), "boom")

    def test_unpicklable_exception_degrades_instead_of_raising(self) -> None:
        # An exception holding an unpicklable object (a lock) must not raise out of serialize_failure --
        # otherwise the worker's failure path itself throws, the processor dies, and the client sees an
        # opaque ProcessorDiedError instead of the real error.
        restored = deserialize_failure(serialize_failure(RuntimeError("bad", threading.Lock())))
        self.assertIsInstance(restored, TaskExceptionNotSerializableError)
        self.assertIn("RuntimeError", str(restored))
        self.assertIn("bad", str(restored))

    def test_locally_defined_exception_class_round_trips_unchanged(self) -> None:
        """The class, what its own __init__() sets, and the traceback all arrive."""

        class LocallyDefinedError(Exception):
            def __init__(self, code: int, text: str) -> None:
                super().__init__(f"{code}: {text}")
                self.code = code

        try:
            raise LocallyDefinedError(3, "boom")
        except LocallyDefinedError as error:
            restored = deserialize_failure(serialize_failure(error))

        assert isinstance(restored, LocallyDefinedError)
        self.assertEqual((str(restored), restored.code), ("3: boom", 3))
        self.assertEqual(traceback.extract_tb(restored.__traceback__)[-1].line, 'raise LocallyDefinedError(3, "boom")')

    def test_exception_with_broken_str_still_serializes(self) -> None:
        class BrokenStr(Exception):
            @override
            def __str__(self) -> str:
                raise RuntimeError("str blew up")

        # Even if str(exp) fails while building the degraded message, bytes must still be produced.
        restored = deserialize_failure(serialize_failure(BrokenStr(threading.Lock())))
        self.assertIsInstance(restored, TaskExceptionNotSerializableError)
        self.assertIn("BrokenStr", str(restored))


if __name__ == "__main__":
    unittest.main()
