import dataclasses
import platform
import re
import sys
import unittest
from typing import Optional, Set
from unittest import mock

import cloudpickle
import numpy as np

from scaler.utility.metadata.worker_info import WorkerInfo, _get_installed_packages, describe_worker, get_worker_info
from scaler.utility.network_util import get_hostname

HERE = f"Worker host {get_hostname()}, Python {platform.python_version()}"


class TestWorkerInfo(unittest.TestCase):
    def test_names_the_host_the_python_and_every_package(self) -> None:
        worker = get_worker_info(ValueError())

        self.assertEqual((worker.host, worker.python_version), (get_hostname(), platform.python_version()))
        self.assertEqual(worker.packages["cloudpickle"], cloudpickle.__version__)
        assert worker.imported_modules is not None
        self.assertLess({"numpy", "cloudpickle", "scaler"}, worker.imported_modules)

    def test_finds_the_failed_import_behind_an_error(self) -> None:
        """The client can then say which version of that package it has."""
        error = ValueError()
        error.__cause__ = RuntimeError()
        error.__cause__.__context__ = ModuleNotFoundError(name="not_installed.part")
        error.__cause__.__context__.__cause__ = error  # `raise error from error` makes such a circle too

        imported_modules = get_worker_info(error).imported_modules

        assert imported_modules is not None
        self.assertIn("not_installed", imported_modules)

    def test_ignores_a_failed_import_whose_name_is_no_text(self) -> None:
        self.assertEqual(get_worker_info(ImportError(name=5)), get_worker_info(ValueError()))  # type: ignore[arg-type]

    def test_reads_the_packages_when_an_entry_of_the_path_is_no_string(self) -> None:
        """`sys.path.append(os.environ.get("NOT_SET"))` leaves one behind, and imports skip it."""
        _get_installed_packages.cache_clear()
        with mock.patch.object(sys, "path", [None, *sys.path]):
            self.assertEqual(get_worker_info(ValueError()).packages["cloudpickle"], cloudpickle.__version__)

    def test_the_error_of_a_nested_task_keeps_its_worker(self) -> None:
        error = ValueError()
        error.worker_info = nested = _worker_with({"numpy"})  # type: ignore[attr-defined]

        self.assertIs(get_worker_info(error), nested)


class TestDescribeWorker(unittest.TestCase):
    def test_the_same_environment_needs_one_line(self) -> None:
        self.assertEqual(describe_worker(get_worker_info(ValueError())), HERE)

    def test_another_python_minor_version(self) -> None:
        worker = dataclasses.replace(get_worker_info(ValueError()), python_version="3.99.1")

        self.assertEqual(
            describe_worker(worker).splitlines(),
            [
                f"Worker host {get_hostname()}, Python 3.99.1 (client: Python {platform.python_version()})",
                "A function or class that the client's script defines needs the same Python minor version.",
            ],
        )

    def test_names_the_packages_that_the_task_had_imported_and_that_differ(self) -> None:
        worker = _worker_with({"numpy", "cloudpickle"}, numpy="1.0", psutil="1.0", tblib=None)

        self.assertEqual(
            describe_worker(worker).splitlines(),
            [
                HERE,
                "Packages that differ, as name (worker version, client version):",
                f"  numpy (1.0, {np.__version__})",
                "  and 2 more, see error.worker_info.packages",
            ],
        )

    def test_is_silent_about_packages_that_the_task_had_not_imported(self) -> None:
        """Between a user's environment and a worker's image, they are too many to list with every error."""
        self.assertEqual(describe_worker(_worker_with({"numpy"}, psutil="1.0", tblib=None)), HERE)

    def test_says_that_a_package_is_missing_on_the_worker(self) -> None:
        worker = _worker_with({"numpy"}, numpy=None)

        self.assertIn(f"  numpy (missing, {np.__version__})", describe_worker(worker).splitlines())

    def test_takes_the_modules_of_the_client_when_the_process_died(self) -> None:
        worker = dataclasses.replace(_worker_with(set(), numpy="1.0"), imported_modules=None)

        self.assertIn(f"  numpy (1.0, {np.__version__})", describe_worker(worker).splitlines())

    def test_a_long_list_takes_several_lines(self) -> None:
        modules = {"numpy", "cloudpickle", "psutil", "tblib", "bidict"}
        worker = _worker_with(modules, numpy="1", cloudpickle="1", psutil="1", tblib="1", bidict="1")

        names = [re.findall(r"(\S+) \(1, ", line) for line in describe_worker(worker).splitlines()[2:]]

        self.assertEqual(names, [["bidict", "cloudpickle", "numpy", "psutil"], ["tblib"]])


def _worker_with(imported_modules: Set[str], **versions: Optional[str]) -> WorkerInfo:
    """A worker that differs from this environment only in the versions of some packages, None for a missing one."""
    packages = {**get_worker_info().packages, **versions}
    return dataclasses.replace(
        get_worker_info(),
        packages={name: version for name, version in packages.items() if version is not None},
        imported_modules=imported_modules,
    )


if __name__ == "__main__":
    unittest.main()
