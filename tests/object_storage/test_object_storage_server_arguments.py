import unittest
from typing import Dict, Tuple

from scaler.object_storage.object_storage_server import ObjectStorageServer

# a lone surrogate, as Python decodes bytes that are not UTF-8 from a hostname or a file name
NOT_UTF8 = "bad\udcff"


def _run(logging_paths: Tuple[str, ...], resource_attributes: Dict[str, str]) -> None:
    ObjectStorageServer().run(
        "tcp://127.0.0.1:0", "oss", "INFO", "%(message)s", logging_paths, None, None, None, (resource_attributes, False)
    )


class TestObjectStorageServerArguments(unittest.TestCase):
    def test_a_resource_attribute_that_is_not_utf8_raises(self) -> None:
        with self.assertRaises(UnicodeEncodeError):
            _run(("/dev/stdout",), {"host.name": NOT_UTF8})

    def test_a_logging_path_that_is_not_utf8_raises(self) -> None:
        with self.assertRaises(UnicodeEncodeError):
            _run((NOT_UTF8,), {})
