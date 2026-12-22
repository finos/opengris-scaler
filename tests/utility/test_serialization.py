import dataclasses
import json
import sys
import threading
import traceback
import types
import unittest

from typing_extensions import override

from scaler.utility.exceptions import TaskExceptionNotSerializableError
from scaler.utility.metadata.worker_info import describe_worker, get_worker_info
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

    def test_an_exception_that_the_client_cannot_load_keeps_its_text(self) -> None:
        """Its package may be missing on the client. The error of the task must not turn into one about the package."""
        module = types.ModuleType("only_on_the_worker")
        exec("class OddNumberError(Exception): pass", module.__dict__)
        sys.modules[module.__name__] = module
        try:
            payload = serialize_failure(module.OddNumberError("7"), get_worker_info())
        finally:
            del sys.modules[module.__name__]

        restored = deserialize_failure(payload)

        self.assertIsInstance(restored, TaskExceptionNotSerializableError)
        self.assertEqual(str(restored), "OddNumberError: 7 (the client cannot load this exception)")
        self.assertIsInstance(restored.__cause__, ModuleNotFoundError)
        self.assertTrue(hasattr(restored, "worker_info"))

    def test_the_client_learns_where_the_task_failed(self) -> None:
        """Also for a class that pickles itself, or that refuses new attributes."""

        @dataclasses.dataclass(frozen=True)
        class FrozenError(Exception):
            code: int

        worker = get_worker_info(ValueError())
        for error in (ValueError("boom"), json.JSONDecodeError("boom", "{", 1), FrozenError(3)):
            with self.subTest(type(error).__name__):
                restored = deserialize_failure(serialize_failure(error, worker))

                self.assertEqual(getattr(restored, "worker_info"), worker)
                self.assertEqual(restored.__notes__, [describe_worker(worker)])

    def test_the_notes_of_the_task_stay_first(self) -> None:
        error = ValueError("boom")
        error.add_note("for the third row")
        worker = get_worker_info(error)

        restored = deserialize_failure(serialize_failure(error, worker))

        self.assertEqual(restored.__notes__, ["for the third row", describe_worker(worker)])

    def test_notes_that_are_no_text_do_not_hide_the_error(self) -> None:
        worker = get_worker_info(ValueError())
        for notes in (None, [1, None]):
            with self.subTest(notes=notes):
                error = ValueError("boom")
                setattr(error, "__notes__", notes)

                restored = deserialize_failure(serialize_failure(error, worker))

                self.assertEqual(repr(restored), "ValueError('boom')")
                self.assertEqual(restored.__notes__, [*(notes or ()), describe_worker(worker)])

    def test_the_error_of_a_nested_task_is_compared_with_the_outermost_client_only(self) -> None:
        worker = dataclasses.replace(get_worker_info(), host="nested")
        error = deserialize_failure(serialize_failure(ValueError("boom"), worker))
        error.__notes__[0] = f"{error.__notes__[0]} (client: the worker of the outer task)"

        restored = deserialize_failure(serialize_failure(error, get_worker_info(error)))

        self.assertEqual(restored.__notes__, [describe_worker(worker)])

    def test_a_chain_of_causes_that_is_too_long_to_pickle_keeps_its_text(self) -> None:
        """A function that wraps the error of its own call in another one raises such a chain when it never stops."""
        error = ValueError("level 0")
        for level in range(1, 2 * sys.getrecursionlimit()):
            cause, error = error, ValueError(f"level {level}")
            error.__cause__ = cause

        restored = deserialize_failure(serialize_failure(error))

        self.assertIsInstance(restored, TaskExceptionNotSerializableError)
        self.assertEqual(str(restored), f"ValueError: {error}")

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
