"""Builds the worker image of ``tests/worker_manager/cloud/aws_eks/test_cluster.py`` from a Scaler wheel.

``python -m tests.worker_manager.cloud.aws_eks.worker_image <wheel> <image> <base image>`` builds the image:

1. It installs the wheel into a new virtual environment.
2. It copies that environment and the Python it runs on into the image, at the paths they have here.
3. It copies the shared libraries that the extensions load from outside the system directories, at their paths too.

The base image must carry this host's C library, such as the same Ubuntu release.
Nothing is compiled, so the image builds in seconds.

``DOCKER`` is the Docker command (default ``docker``).

This is not a test module itself, and is named so that test discovery skips it.
"""

import glob
import os
import shlex
import subprocess
import sys
import tarfile
import tempfile
from typing import List, Set

DOCKER = shlex.split(os.environ.get("DOCKER", "docker"))

# Libraries every base image has: the C and C++ runtimes.
SYSTEM_LIBRARY_DIRECTORIES = ("/lib", "/lib64", "/usr/lib", "/usr/lib64")


def _run(*command: str) -> str:
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout


def _foreign_libraries(environment: str) -> Set[str]:
    """The shared libraries the environment's extensions load from outside the system directories."""
    libraries: Set[str] = set()
    extensions = os.path.join(environment, "lib", "python*", "site-packages", "scaler", "**", "*.so")
    for extension in glob.glob(extensions, recursive=True):
        for line in _run("ldd", extension).splitlines():
            parts = line.split("=>")
            if len(parts) != 2:
                continue
            path = parts[1].split("(")[0].strip()
            if path and not path.startswith(SYSTEM_LIBRARY_DIRECTORIES) and os.path.exists(path):
                libraries.add(path)
    return libraries


def _python_home(environment: str) -> str:
    """The Python install the environment runs on, as its pyvenv.cfg names it: possibly through a link."""
    with open(os.path.join(environment, "pyvenv.cfg")) as configuration:
        for line in configuration:
            key, _, value = line.partition("=")
            if key.strip() == "home":
                return os.path.dirname(value.strip())
    raise ValueError(f"{environment} has no home in its pyvenv.cfg")


def build(wheel: str, image: str, base_image: str) -> None:
    with tempfile.TemporaryDirectory(prefix="scaler-eks-worker-") as work:
        _build_in(work, wheel, image, base_image)


def _build_in(work: str, wheel: str, image: str, base_image: str) -> None:
    environment = os.path.join(work, "venv")
    _run("uv", "venv", "--python", sys.executable, environment)
    _run("uv", "pip", "install", "--python", os.path.join(environment, "bin", "python"), wheel)

    libraries = _foreign_libraries(environment)
    paths: List[str] = [environment, _python_home(environment), *sorted(libraries)]

    archive = os.path.join(work, "root.tar")
    with tarfile.open(archive, "w") as root:
        for path in paths:
            root.add(path, arcname=path.lstrip("/"))
            # A library or a Python install is often a link: take what it points to too.
            if os.path.islink(path):
                target = os.path.realpath(path)
                root.add(target, arcname=target.lstrip("/"))

    library_path = ":".join(sorted({os.path.dirname(library) for library in libraries}))
    with open(os.path.join(work, "Dockerfile"), "w") as dockerfile:
        dockerfile.write(
            f"FROM {base_image}\n"
            "ADD root.tar /\n"
            f"ENV PATH={os.path.join(environment, 'bin')}:/usr/local/bin:/usr/bin:/bin\n"
            f"ENV LD_LIBRARY_PATH={library_path}\n"
            "ENV PYTHONUNBUFFERED=1\n"
        )
    subprocess.run([*DOCKER, "build", "--quiet", "--tag", image, work], check=True)
    print(f"built {image} with {os.path.basename(wheel)} and {len(libraries)} shared libraries")


if __name__ == "__main__":
    build(*sys.argv[1:])
