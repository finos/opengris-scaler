import dataclasses
import functools
import importlib.metadata
import logging
import platform
import re
import sys
from typing import Dict, List, Optional, Set

from scaler.utility.network_util import get_hostname

logger = logging.getLogger(__name__)

NOTE_PREFIX = "Worker host "
PACKAGES_PER_LINE = 4


@dataclasses.dataclass(frozen=True)
class WorkerInfo:
    """Where a task failed: `worker_info` of the exception that the client raises."""

    host: str
    python_version: str
    packages: Dict[str, str]  # the version of every installed package, by its name in lower case with dashes
    imported_modules: Optional[Set[str]]  # what the task's process had imported or could not import, None if it died


def get_worker_info(exception: Optional[BaseException] = None) -> WorkerInfo:
    """`exception` is what the task raised in this process, None if the process of the task died."""
    if exception is None:
        imported_modules = None
    elif isinstance(nested_worker_info := vars(exception).get("worker_info"), WorkerInfo):
        return nested_worker_info  # the task waited for another one, and that one failed
    else:
        imported_modules = _get_imported_modules() | _get_failed_imports(exception)

    return WorkerInfo(get_hostname(), platform.python_version(), _get_installed_packages(), imported_modules)


def describe_worker(worker: WorkerInfo) -> str:
    """What the client notes on the exception: the worker's host and Python, and the packages that differ."""
    lines = [f"{NOTE_PREFIX}{worker.host}, Python {worker.python_version}"]

    client_python_version = platform.python_version()
    if worker.python_version != client_python_version:
        lines[0] += f" (client: Python {client_python_version})"

    if worker.python_version.split(".")[:2] != client_python_version.split(".")[:2]:
        lines.append("A function or class that the client's script defines needs the same Python minor version.")

    return "\n".join([*lines, *_describe_packages(worker)])


def _describe_packages(worker: WorkerInfo) -> List[str]:
    """Names only the packages that the task's process had imported: between two machines, most packages differ."""
    installed = _get_installed_packages()
    differing = {name for name, version in installed.items() if worker.packages.get(name) != version}
    if not differing:
        return []

    # Nobody knows what a process that died had imported. The client's own modules are the best guess.
    modules = _get_imported_modules() if worker.imported_modules is None else worker.imported_modules
    used = differing & {name for module in modules for name in _get_packages_by_module().get(module, ())}
    if not used:
        return []

    packages = [f"{name} ({worker.packages.get(name, 'missing')}, {installed[name]})" for name in sorted(used)]
    rows = [
        ", ".join(packages[start : start + PACKAGES_PER_LINE]) for start in range(0, len(packages), PACKAGES_PER_LINE)
    ]
    lines = ["Packages that differ, as name (worker version, client version):", "  " + ",\n  ".join(rows)]
    if len(differing) > len(used):
        lines.append(f"  and {len(differing) - len(used)} more, see error.worker_info.packages")

    return lines


def _get_imported_modules() -> Set[str]:
    return {name.partition(".")[0] for name in list(sys.modules)} - sys.stdlib_module_names


def _get_failed_imports(exception: BaseException) -> Set[str]:
    """The modules that are missing or that failed to load, which Python takes out of the imported ones."""
    modules: Set[str] = set()
    seen: Set[int] = set()
    current: Optional[BaseException] = exception
    while current is not None and id(current) not in seen:  # `raise error from error` refers to itself
        seen.add(id(current))
        if isinstance(current, ImportError) and isinstance(current.name, str):
            modules.add(current.name.partition(".")[0])
        current = current.__cause__ or current.__context__

    return modules


@functools.cache  # reads a file of every package, 0.2 s for 150 of them
def _get_installed_packages() -> Dict[str, str]:
    packages: Dict[str, str] = {}
    path = [entry for entry in sys.path if isinstance(entry, str)]  # imports skip other entries, distributions() fails
    for distribution in importlib.metadata.distributions(path=path):
        try:
            name, version = _normalize(distribution.metadata["Name"]), distribution.version
        except Exception:  # a broken package must not hide the error of the task
            logger.warning(f"cannot read the name and version of a package: {distribution!r}", exc_info=True)
            continue

        packages.setdefault(name, version)  # the first one on the path is the one that gets imported

    return packages


@functools.cache  # reads the file list of every package, 0.2 to 0.6 s for 150 of them
def _get_packages_by_module() -> Dict[str, Set[str]]:
    try:
        packages_by_module = importlib.metadata.packages_distributions()
        return {module: set(map(_normalize, names)) for module, names in packages_by_module.items()}
    except Exception:  # a broken package must not hide the error of the task
        logger.warning("cannot read which packages the imported modules belong to", exc_info=True)
        return {}


def _normalize(package_name: str) -> str:
    return re.sub(r"[-_.]+", "-", package_name).lower()
