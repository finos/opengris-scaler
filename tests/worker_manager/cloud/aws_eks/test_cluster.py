"""End-to-end tests of the aws_eks worker manager against an EKS cluster in floci, the AWS emulator.

The scheduler, object storage and worker manager run here, and find the cluster through floci's EKS API.
Each unit is a pod of a Deployment of the worker image, which ``worker_image.py`` builds.
The child worker manager in each pod dials this host.

Set SCALER_EKS_E2E=1 to run them, after ``floci_cluster.py up`` and ``load-image``, and:

- SCALER_EKS_E2E_DIRECTORY: the directory ``floci_cluster.py up`` wrote.
- SCALER_EKS_E2E_CLUSTER: the cluster's name.
- SCALER_EKS_E2E_IMAGE: the worker image, already in the cluster's image store.
- FLOCI_ENDPOINT: floci's address, http://localhost:4566 by default.
- DOCKER: the Docker command, ``docker`` by default, which stops a pod's first process on the cluster's node.
"""

import json
import os
import secrets
import select
import shlex
import shutil
import signal
import socket
import socketserver
import string
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import Future
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set

from typing_extensions import override

from scaler import Client

if os.environ.get("SCALER_EKS_E2E") != "1":
    raise unittest.SkipTest("the aws_eks end-to-end tests need an EKS cluster in floci: set SCALER_EKS_E2E=1")

DIRECTORY = os.environ["SCALER_EKS_E2E_DIRECTORY"]
CLUSTER = os.environ["SCALER_EKS_E2E_CLUSTER"]
WORKER_IMAGE = os.environ["SCALER_EKS_E2E_IMAGE"]
FLOCI_ENDPOINT = os.environ.get("FLOCI_ENDPOINT", "http://localhost:4566")
DOCKER = shlex.split(os.environ.get("DOCKER", "docker"))
NODE_CONTAINER = f"floci-aws-eks-{CLUSTER}"  # floci runs the cluster's one node as this k3s container
REPOSITORY = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(__file__)))))
KUBECONFIG = os.path.join(DIRECTORY, "kubeconfig")
with open(os.path.join(DIRECTORY, "host-address")) as host_address_file:
    HOST_FROM_PODS = host_address_file.read().strip()
with open(os.path.join(DIRECTORY, "access-key.json")) as access_key_file:
    ACCESS_KEY = json.load(access_key_file)

BIN_DIRECTORY = os.path.dirname(sys.executable)
MANAGER_ID = "eks-e2e"
ANNOTATION_KEY = "scaler/worker-manager"
READY_FILE = "/tmp/scaler-ready"
# The downward API gives each pod its name, the unit id its worker manager reports.
POD_NAME_FIELD = {"fieldPath": "metadata.name"}
MAX_TASK_CONCURRENCY = 8

# How long the restart test keeps the worker manager down: its units keep serving meanwhile.
MANAGER_DOWN_SECONDS = 10
# The capability scaling policy asks for a worker per 5 tasks: 6 tasks ask for 2.
TASKS_FOR_TWO_WORKERS = 6
# Kubernetes ranks pods by log2 of how long they have been ready: this puts the first pod a rank above the second.
FIRST_POD_HEAD_START_SECONDS = 45
UNITS_TIMEOUT_SECONDS = 180
TASKS_TIMEOUT_SECONDS = 300
POLL_INTERVAL_SECONDS = 1.0
PROCESS_STOP_TIMEOUT_SECONDS = 30
LOG_TAIL_CHARACTERS = 20000
PROXY_BUFFER_BYTES = 65536

# The fault tests shorten every timeout they wait for, so that each takes a few minutes.
FAULT_UNIT_TIMEOUT_SECONDS = 20
CLIENT_TIMEOUT_SECONDS = 15
DRAIN_TIMEOUT_SECONDS = 15
# Far beyond what a test waits: a pod that stops in time was killed after the worker manager's grace period.
LONG_GRACE_SECONDS = 600
HEARTBEAT_INTERVAL_SECONDS = 1
LIVENESS_PROBE_THRESHOLD_SECONDS = 10
LIVENESS_PROBE = "test $(( $(date +%s) - $(stat -c %Y {file}) )) -lt {threshold}"  # the probe of the docs

# Submits a task, which the recorder holds, and waits: the test kills this process while the task runs.
HELD_CLIENT_SCRIPT = """
import sys, time
from scaler import Client
from tests.worker_manager.cloud.aws_eks.test_cluster import _submit
address, recorder_port, capability, tag = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
with Client(address=address) as client:
    future = _submit(client, tag, capability, 0, recorder_port)
    print("submitted", flush=True)
    time.sleep(3600)
"""


def _kubectl(*args: str, stdin: Optional[str] = None) -> str:
    completed = subprocess.run(
        ["kubectl", "--kubeconfig", KUBECONFIG, *args], input=stdin, capture_output=True, text=True, check=False
    )
    if completed.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)} failed: {completed.stderr}")
    return completed.stdout


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("0.0.0.0", 0))
        return probe.getsockname()[1]


def _wait_for(predicate: Callable[[], bool], timeout_seconds: float, what: str) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out after {timeout_seconds}s waiting for {what}")
        time.sleep(POLL_INTERVAL_SECONDS)


class _RunRecorder:
    """Records the runs of each task, which report their tag and pod over TCP to this host.

    It holds every run of a held tag until the test releases it.
    """

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._runs: Dict[str, List[str]] = {}
        self._held: Set[str] = set()
        recorder = self

        class _Handler(socketserver.StreamRequestHandler):
            @override
            def handle(self) -> None:
                tag, pod = self.rfile.readline().decode().split()
                with recorder._condition:
                    recorder._runs.setdefault(tag, []).append(pod)
                    recorder._condition.wait_for(lambda: tag not in recorder._held)
                self.wfile.write(b"go\n")

        self._server = socketserver.ThreadingTCPServer(("0.0.0.0", 0), _Handler)
        self._server.daemon_threads = True
        self.port = self._server.server_address[1]
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def hold(self, tags: Iterable[str]) -> None:
        with self._condition:
            self._held.update(tags)

    def release(self, tags: Iterable[str]) -> None:
        with self._condition:
            self._held.difference_update(tags)
            self._condition.notify_all()

    def runs(self) -> Dict[str, List[str]]:
        with self._condition:
            return {tag: list(pods) for tag, pods in self._runs.items()}

    def close(self) -> None:
        with self._condition:
            self._held.clear()
            self._condition.notify_all()
        self._server.shutdown()
        self._server.server_close()


class _ConnectProxy:
    """An HTTPS proxy that tunnels every CONNECT, and records where each one went."""

    def __init__(self) -> None:
        self.tunnels: List[str] = []
        proxy = self

        class _Handler(socketserver.StreamRequestHandler):
            @override
            def handle(self) -> None:
                method, target, _ = self.rfile.readline().decode().split()
                while self.rfile.readline() not in (b"\r\n", b""):
                    pass
                host, port = target.rsplit(":", 1)
                assert method == "CONNECT", method
                proxy.tunnels.append(target)
                with socket.create_connection((host, int(port))) as upstream:
                    self.wfile.write(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    _relay(self.connection, upstream)

        self._server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), _Handler)
        self._server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}"
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def _relay(client: socket.socket, upstream: socket.socket) -> None:
    while True:
        readable, _, _ = select.select([client, upstream], (), ())
        for source in readable:
            data = source.recv(PROXY_BUFFER_BYTES)
            if not data:
                return
            (upstream if source is client else client).sendall(data)


def _make_task() -> Callable[[str, float, str, int], str]:
    """A task that reports its run to the recorder, waits until the test releases it, sleeps, and returns its pod.

    It is made in a function, so that cloudpickle sends it by value: the pods cannot import this module."""

    def recorded(tag: str, seconds: float, host: str, port: int) -> str:
        import socket as pod_socket
        import time as pod_time

        with pod_socket.create_connection((host, port)) as connection:
            connection.sendall(f"{tag} {pod_socket.gethostname()}\n".encode())
            connection.makefile().readline()
        pod_time.sleep(seconds)
        return pod_socket.gethostname()

    return recorded


def _submit(client: Client, tag: str, capability: str, seconds: float, recorder_port: int) -> Future[str]:
    arguments = (tag, seconds, HOST_FROM_PODS, recorder_port)
    return client.submit_verbose(_make_task(), arguments, {}, capabilities={capability: -1})


def _run_tasks(
    scheduler_address: str, tasks: Dict[str, int], task_seconds: float, recorder_port: int
) -> Dict[str, str]:
    """Runs `tasks[capability]` tasks per capability, and returns the pod of each, by tag."""
    with Client(address=scheduler_address) as client:
        futures = {
            f"{capability}-{index}": _submit(client, f"{capability}-{index}", capability, task_seconds, recorder_port)
            for capability, count in tasks.items()
            for index in range(count)
        }
        return {tag: future.result(timeout=TASKS_TIMEOUT_SECONDS) for tag, future in futures.items()}


class _BackgroundTasks:
    """Runs `_run_tasks` in a thread, so a test can act on the cluster while the tasks run."""

    def __init__(self, *arguments: Any) -> None:
        self._result: Dict[str, str] = {}
        self._error: Optional[BaseException] = None
        self._thread = threading.Thread(target=self._run, args=arguments, daemon=True)
        self._thread.start()

    def _run(self, *arguments: Any) -> None:
        try:
            self._result = _run_tasks(*arguments)
        except BaseException as error:
            self._error = error

    def join(self) -> Dict[str, str]:
        self._thread.join(TASKS_TIMEOUT_SECONDS)
        if self._error is not None:
            raise self._error
        return self._result


class TestEKSWorkerManager(unittest.TestCase):
    """One namespace with three Deployments, and storage, scheduler and worker manager processes on this host."""

    @override
    def setUp(self) -> None:
        suffix = "".join(secrets.choice(string.ascii_lowercase + string.digits) for _ in range(6))
        self.namespace = f"scaler-e2e-{suffix}"
        self.directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.directory, ignore_errors=True)
        self.recorder = _RunRecorder()
        self.addCleanup(self.recorder.close)

        self.scheduler_port = _free_port()
        self.storage_port = _free_port()
        self.children_port = _free_port()
        self.scheduler_address = f"tcp://127.0.0.1:{self.scheduler_port}"
        self._start("storage", "scaler_object_storage_server", f"tcp://0.0.0.0:{self.storage_port}")
        self.schedulers: List[subprocess.Popen[bytes]] = []
        self.start_scheduler()
        self.managers: List[subprocess.Popen[bytes]] = []

    def start_scheduler(self) -> subprocess.Popen[bytes]:
        # The shutdown test calls Client.shutdown(), which a protected scheduler refuses.
        scheduler_config = os.path.join(self.directory, "scheduler.toml")
        with open(scheduler_config, "w") as config_file:
            config_file.write(f"[scheduler]\nprotected = false\nclient_timeout_seconds = {CLIENT_TIMEOUT_SECONDS}\n")
        scheduler = self._start(
            f"scheduler-{len(self.schedulers) + 1}",
            "scaler_scheduler",
            f"tcp://0.0.0.0:{self.scheduler_port}",
            "--config",
            scheduler_config,
            "--object-storage-address",
            f"tcp://127.0.0.1:{self.storage_port}",
            "--advertised-object-storage-address",
            f"tcp://{HOST_FROM_PODS}:{self.storage_port}",
            "--policy-content",
            "allocate=capability; scaling=capability",
        )
        self.schedulers.append(scheduler)
        return scheduler

    def create_deployments(
        self,
        unit_kind: str = "replica",
        pod_options: Sequence[str] = (),
        grace_seconds: int = PROCESS_STOP_TIMEOUT_SECONDS,
    ) -> None:
        """capa and capb run this test's units, and `another` belongs to another worker manager.

        `pod_options` go to the start command of every pod.
        """
        _kubectl("create", "namespace", self.namespace)
        self.addCleanup(_kubectl, "delete", "namespace", self.namespace, "--wait=false")
        self.addCleanup(self._print_namespace)
        deployments = [
            self._deployment("capa", MANAGER_ID, "capA", 2, pod_options, grace_seconds),
            self._deployment("capb", MANAGER_ID, "capB", 1, pod_options, grace_seconds),
            self._deployment("another", "another-manager", "capA", 2, pod_options, grace_seconds),
        ]
        _kubectl("apply", "-f", "-", stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": deployments}))
        self.unit_kind = unit_kind

    def _deployment(
        self,
        name: str,
        manager_id: str,
        capabilities: str,
        workers_per_unit: int,
        pod_options: Sequence[str],
        grace_seconds: int,
    ) -> Dict[str, Any]:
        command = [
            "scaler_worker_manager",
            "baremetal_native",
            f"tcp://{HOST_FROM_PODS}:{self.scheduler_port}",
            "--worker-manager-id",
            manager_id,
            "--parent-address",
            f"tcp://{HOST_FROM_PODS}:{self.children_port}",
            "--unit-id",
            "$(POD_NAME)",
            "--max-task-concurrency",
            str(workers_per_unit),
            "--per-worker-capabilities",
            capabilities,
            "--ready-file",
            READY_FILE,
            *pod_options,
        ]
        return {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": name,
                "namespace": self.namespace,
                "annotations": {
                    ANNOTATION_KEY: manager_id,
                    "scaler/capabilities": capabilities,
                    "scaler/workers-per-unit": str(workers_per_unit),
                },
            },
            "spec": {
                "replicas": 0,
                "selector": {"matchLabels": {"app": name}},
                "template": {
                    "metadata": {"labels": {"app": name}},
                    "spec": {
                        "terminationGracePeriodSeconds": grace_seconds,
                        "containers": [
                            {
                                "name": "unit",
                                "image": WORKER_IMAGE,
                                "imagePullPolicy": "IfNotPresent",
                                "command": command,
                                "env": [{"name": "POD_NAME", "valueFrom": {"fieldRef": POD_NAME_FIELD}}],
                                "readinessProbe": {"exec": {"command": ["test", "-f", READY_FILE]}, "periodSeconds": 2},
                                "resources": {"requests": {"cpu": "50m", "memory": "128Mi"}},
                            }
                        ],
                    },
                },
            },
        }

    def _start(
        self, name: str, program: str, *args: str, env: Optional[Dict[str, str]] = None
    ) -> subprocess.Popen[bytes]:
        log_path = os.path.join(self.directory, f"{name}.log")
        log = open(log_path, "w")
        self.addCleanup(log.close)
        process = subprocess.Popen(
            [os.path.join(BIN_DIRECTORY, program), *args], stdout=log, stderr=subprocess.STDOUT, env=env
        )
        self.addCleanup(self._stop, process)
        # pytest shows what a test prints only when it fails.
        self.addCleanup(self._print_log, name, log_path)
        return process

    @staticmethod
    def _stop(process: "subprocess.Popen[Any]") -> None:
        if process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(PROCESS_STOP_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def _print_namespace(self) -> None:
        """The objects, the logs of the pods and the events: the namespace goes with the test."""
        namespace = ["--namespace", self.namespace]
        print(f"----- namespace {self.namespace} -----")
        print(_kubectl("get", "deployments,jobs,pods", "--output", "wide", *namespace))
        print(_kubectl("logs", "--selector", "app", "--prefix", "--tail", "100", "--ignore-errors", *namespace))
        print(_kubectl("get", "events", "--sort-by", ".lastTimestamp", *namespace))

    @staticmethod
    def _print_log(name: str, log_path: str) -> None:
        with open(log_path) as log:
            print(f"----- {name} log -----\n{log.read()[-LOG_TAIL_CHARACTERS:]}")

    def start_manager(
        self, scale_down_cooldown_seconds: int, *options: str, with_key: bool = True, with_cluster: bool = True
    ) -> subprocess.Popen[bytes]:
        env = {key: value for key, value in os.environ.items() if not key.startswith("AWS_")}
        env["AWS_ENDPOINT_URL_EKS"] = FLOCI_ENDPOINT
        if with_key:
            env["AWS_ACCESS_KEY_ID"], env["AWS_SECRET_ACCESS_KEY"] = ACCESS_KEY["id"], ACCESS_KEY["secret"]
        manager = self._start(
            f"manager-{len(self.managers) + 1}",
            "scaler_worker_manager",
            "aws_eks",
            self.scheduler_address,
            "--worker-manager-id",
            MANAGER_ID,
            "--children-address",
            f"tcp://0.0.0.0:{self.children_port}",
            *(("--eks-cluster", CLUSTER) if with_cluster else ()),
            "--deployment-annotation",
            f"{ANNOTATION_KEY}={MANAGER_ID}",
            "--namespace",
            self.namespace,
            "--unit-kind",
            self.unit_kind,
            "--max-task-concurrency",
            str(MAX_TASK_CONCURRENCY),
            "--scale-down-cooldown-seconds",
            str(scale_down_cooldown_seconds),
            *options,
            env=env,
        )
        self.managers.append(manager)
        return manager

    def manager_log(self, number: int) -> str:
        with open(os.path.join(self.directory, f"manager-{number}.log")) as log:
            return log.read()

    def replicas(self, name: str) -> int:
        deployment = json.loads(_kubectl("get", "deployment", name, "-n", self.namespace, "-o", "json"))
        return deployment["spec"].get("replicas", 0)

    def pods(self) -> List[Dict[str, Any]]:
        return json.loads(_kubectl("get", "pods", "-n", self.namespace, "-o", "json"))["items"]

    def running_pod_names(self) -> List[str]:
        return sorted(
            pod["metadata"]["name"]
            for pod in self.pods()
            if pod["status"].get("phase") == "Running" and "deletionTimestamp" not in pod["metadata"]
        )

    def jobs(self) -> List[Dict[str, Any]]:
        return json.loads(_kubectl("get", "jobs", "-n", self.namespace, "-o", "json"))["items"]

    def task_runs(self) -> Dict[str, int]:
        return {tag: len(pods) for tag, pods in self.recorder.runs().items()}

    def ready_replicas(self, name: str) -> int:
        deployment = json.loads(_kubectl("get", "deployment", name, "-n", self.namespace, "-o", "json"))
        return deployment["status"].get("readyReplicas", 0)

    def freeze_pod(self, pod: str) -> None:
        """Stop the first process of the pod with SIGSTOP from the node: the pod's own namespace cannot signal it."""
        node = [*DOCKER, "exec", NODE_CONTAINER]
        selector = [
            "--label",
            f"io.kubernetes.pod.name={pod}",
            "--label",
            f"io.kubernetes.pod.namespace={self.namespace}",
        ]
        container = subprocess.run(
            [*node, "crictl", "ps", "--quiet", *selector], capture_output=True, text=True, check=True
        )
        (container_id,) = container.stdout.split()
        template = ["--output", "go-template", "--template", "{{.info.pid}}"]
        pid = subprocess.run(
            [*node, "crictl", "inspect", *template, container_id], capture_output=True, text=True, check=True
        )
        subprocess.run([*node, "kill", "-STOP", pid.stdout.strip()], check=True)

    def pause(self, process: subprocess.Popen[bytes]) -> None:
        """SIGSTOP a process of this host, which the test resumes before it stops it."""
        process.send_signal(signal.SIGSTOP)  # pyrefly: ignore[missing-attribute, unused-ignore]
        self.addCleanup(self._resume, process)

    @staticmethod
    def _resume(process: subprocess.Popen[bytes]) -> None:
        if process.poll() is None:
            process.send_signal(signal.SIGCONT)  # pyrefly: ignore[missing-attribute, unused-ignore]

    def start_held_client(self, capability: str, tag: str) -> subprocess.Popen[str]:
        """A client process that submits a task, which the recorder holds, and waits."""
        self.recorder.hold([tag])
        arguments = [self.scheduler_address, str(self.recorder.port), capability, tag]
        client = subprocess.Popen(
            [sys.executable, "-c", HELD_CLIENT_SCRIPT, *arguments], cwd=REPOSITORY, stdout=subprocess.PIPE, text=True
        )
        self.addCleanup(self._stop, client)
        assert client.stdout is not None
        self.assertEqual(client.stdout.readline().strip(), "submitted")
        return client

    @staticmethod
    def liveness_probe_passes(liveness_file: str) -> bool:
        probe = LIVENESS_PROBE.format(file=shlex.quote(liveness_file), threshold=LIVENESS_PROBE_THRESHOLD_SECONDS)
        return subprocess.run(["sh", "-c", probe], check=False).returncode == 0

    def test_tasks_run_on_the_deployment_of_their_capability_and_the_units_go_after(self) -> None:
        self.create_deployments()
        self.start_manager(scale_down_cooldown_seconds=5)
        tasks = {"capA": 6, "capB": 3}
        hosts = _run_tasks(self.scheduler_address, tasks, 2, self.recorder.port)

        for tag, host in hosts.items():
            self.assertTrue(host.startswith("capa-" if tag.startswith("capA") else "capb-"), f"{tag} ran on {host}")
        self.assertEqual(sum(self.task_runs().values()), sum(tasks.values()), "every task ran once")
        _wait_for(lambda: not self.pods(), UNITS_TIMEOUT_SECONDS, "every pod to go")
        self.assertEqual([self.replicas(name) for name in ("capa", "capb", "another")], [0, 0, 0])

    def test_a_restarted_worker_manager_keeps_its_units(self) -> None:
        self.create_deployments()
        first_manager = self.start_manager(scale_down_cooldown_seconds=600)
        tasks = {"capA": 12}
        submitter = _BackgroundTasks(self.scheduler_address, tasks, 10, self.recorder.port)
        self.addCleanup(submitter.join)
        _wait_for(lambda: len(self.task_runs()) >= 4, UNITS_TIMEOUT_SECONDS, "4 tasks running on 2 units")
        units_before = self.running_pod_names()
        self.assertEqual(len(units_before), 2)

        first_manager.kill()
        first_manager.wait()
        time.sleep(MANAGER_DOWN_SECONDS)
        self.assertEqual(self.running_pod_names(), units_before, "units outlive their worker manager")

        self.start_manager(scale_down_cooldown_seconds=600)
        _wait_for(
            lambda: all(f"unit {pod!r} serves" in self.manager_log(2) for pod in units_before),
            UNITS_TIMEOUT_SECONDS,
            "the units to serve the new worker manager",
        )
        self.assertEqual(len(submitter.join()), sum(tasks.values()))
        self.assertEqual({tag: count for tag, count in self.task_runs().items() if count > 1}, {})
        self.assertEqual(self.running_pod_names(), units_before, "no unit was replaced")

    def test_a_scale_down_spares_the_busy_pod_that_kubernetes_would_delete_first(self) -> None:
        """Kubernetes deletes first the pod that has been ready for the shortest time, here the busy one.

        It deletes the idle pod first when that pod stopped being ready before the replica count fell.
        """
        self.create_deployments()
        self.start_manager(scale_down_cooldown_seconds=5)
        tags = ["first", *(f"second-{index}" for index in range(TASKS_FOR_TWO_WORKERS - 1))]
        self.recorder.hold(tags)
        with Client(address=self.scheduler_address) as client:
            futures = {"first": _submit(client, "first", "capB", 0, self.recorder.port)}
            _wait_for(lambda: "first" in self.task_runs(), UNITS_TIMEOUT_SECONDS, "a first pod to run a task")
            first_pod = self.recorder.runs()["first"][0]
            time.sleep(FIRST_POD_HEAD_START_SECONDS)

            futures.update({tag: _submit(client, tag, "capB", 0, self.recorder.port) for tag in tags[1:]})

            def tags_on_second_pod() -> List[str]:
                return [tag for tag, pods in self.recorder.runs().items() if pods[0] != first_pod]

            _wait_for(lambda: bool(tags_on_second_pod()), UNITS_TIMEOUT_SECONDS, "a second pod to run a task")
            busy_tag = tags_on_second_pod()[0]
            second_pod = self.recorder.runs()[busy_tag][0]
            self.recorder.release(tag for tag in tags if tag != busy_tag)

            def first_pod_gone() -> bool:
                return first_pod not in {pod["metadata"]["name"] for pod in self.pods()}

            _wait_for(first_pod_gone, UNITS_TIMEOUT_SECONDS, "the idle first pod to go")
            self.assertIn(second_pod, self.running_pod_names(), "the busy pod stays")
            self.recorder.release([busy_tag])
            hosts = {tag: future.result(timeout=TASKS_TIMEOUT_SECONDS) for tag, future in futures.items()}

        self.assertEqual(hosts[busy_tag], second_pod)
        self.assertEqual({tag: count for tag, count in self.task_runs().items() if count > 1}, {})

    def test_job_mode_runs_each_unit_as_a_job_that_completes(self) -> None:
        self.create_deployments(unit_kind="job")
        self.start_manager(scale_down_cooldown_seconds=5)
        tasks = {"capA": 4, "capB": 2}
        _run_tasks(self.scheduler_address, tasks, 2, self.recorder.port)

        def every_job_done() -> bool:
            return all(job["status"].get("succeeded") == 1 for job in self.jobs())

        _wait_for(every_job_done, UNITS_TIMEOUT_SECONDS, "every Job to complete")
        self.assertEqual(sum(self.task_runs().values()), sum(tasks.values()), "every task ran once")
        self.assertEqual({job["metadata"]["labels"]["scaler/deployment"] for job in self.jobs()}, {"capa", "capb"})
        self.assertEqual([self.replicas(name) for name in ("capa", "capb")], [0, 0], "the Deployments run no pod")

    def test_a_scheduler_shutdown_scales_every_deployment_to_zero_and_ends_the_worker_manager(self) -> None:
        self.create_deployments()
        manager = self.start_manager(scale_down_cooldown_seconds=600)
        _run_tasks(self.scheduler_address, {"capA": 2, "capB": 1}, 1, self.recorder.port)
        self.assertGreater(self.replicas("capa"), 0)

        with Client(address=self.scheduler_address) as client:
            client.shutdown()
        self.assertEqual(manager.wait(UNITS_TIMEOUT_SECONDS), 0)
        self.assertEqual([self.replicas(name) for name in ("capa", "capb")], [0, 0])

    def test_aws_credentials_come_from_a_command(self) -> None:
        credentials = os.path.join(self.directory, "credentials.json")
        with open(credentials, "w") as file:
            json.dump({"Version": 1, "AccessKeyId": ACCESS_KEY["id"], "SecretAccessKey": ACCESS_KEY["secret"]}, file)
        command_runs = os.path.join(self.directory, "credentials-command-runs")
        command = f"sh -c 'echo run >> {command_runs}; cat {credentials}'"
        self.create_deployments()
        self.start_manager(5, "--aws-credentials-command", command, with_key=False)
        self.assertEqual(len(_run_tasks(self.scheduler_address, {"capB": 2}, 1, self.recorder.port)), 2)
        self.assertTrue(os.path.exists(command_runs), "the worker manager ran the command")

    def test_the_api_server_is_reached_through_https_proxy(self) -> None:
        proxy = _ConnectProxy()
        self.addCleanup(proxy.close)
        self.create_deployments()
        self.start_manager(5, "--https-proxy", proxy.url, "--no-proxy", "")
        self.assertEqual(len(_run_tasks(self.scheduler_address, {"capB": 2}, 1, self.recorder.port)), 2)
        api_server = json.loads(_kubectl("config", "view", "--minify", "-o", "json"))["clusters"][0]["cluster"]
        self.assertIn(api_server["server"].removeprefix("https://"), proxy.tunnels)

    def test_a_hung_pod_is_replaced_and_the_task_of_a_killed_client_frees_the_pods(self) -> None:
        """A pod whose first process hangs goes after the worker manager's short grace period, not its own long one.

        Its task runs again on the replacement, and the scheduler cancels it once its client dies, so the pods go.
        """
        self.create_deployments(grace_seconds=LONG_GRACE_SECONDS)
        manager = self.start_manager(5, "--unit-timeout-seconds", str(FAULT_UNIT_TIMEOUT_SECONDS))
        client = self.start_held_client("capA", "held")
        _wait_for(lambda: "held" in self.recorder.runs(), UNITS_TIMEOUT_SECONDS, "the task to run on a pod")
        hung_pod = self.recorder.runs()["held"][0]

        self.freeze_pod(hung_pod)
        _wait_for(
            lambda: hung_pod not in {pod["metadata"]["name"] for pod in self.pods()},
            UNITS_TIMEOUT_SECONDS,
            f"the hung pod to go well before its grace period of {LONG_GRACE_SECONDS}s",
        )
        _wait_for(lambda: len(self.recorder.runs()["held"]) == 2, UNITS_TIMEOUT_SECONDS, "the task to run again")
        self.assertNotEqual(self.recorder.runs()["held"][1], hung_pod)

        client.kill()
        _wait_for(lambda: not self.pods(), UNITS_TIMEOUT_SECONDS, "the pods to go once the client is gone")
        self.assertEqual([self.replicas(name) for name in ("capa", "capb")], [0, 0])
        self.assertIsNone(manager.poll())

    def test_a_restarted_scheduler_keeps_the_pods_and_a_hung_one_ends_the_fleet(self) -> None:
        """The pods serve the next scheduler, and drain once a scheduler hangs for the unit timeout.

        The drain of a task that hangs ends after the pod's --drain-timeout-seconds.
        """
        self.create_deployments(pod_options=["--drain-timeout-seconds", str(DRAIN_TIMEOUT_SECONDS)])
        manager = self.start_manager(600, "--unit-timeout-seconds", str(FAULT_UNIT_TIMEOUT_SECONDS))
        _run_tasks(self.scheduler_address, {"capB": 2}, 1, self.recorder.port)
        pods = self.running_pod_names()

        self.schedulers[0].kill()
        self.schedulers[0].wait()
        self.start_scheduler()
        hosts = _run_tasks(self.scheduler_address, {"capB": 2}, 1, self.recorder.port)
        self.assertLessEqual(set(hosts.values()), set(pods), "the pods serve the next scheduler")
        self.assertEqual(self.running_pod_names(), pods, "no pod was replaced")

        self.start_held_client("capB", "held")
        _wait_for(lambda: "held" in self.recorder.runs(), UNITS_TIMEOUT_SECONDS, "the task to run on a pod")
        self.pause(self.schedulers[1])
        self.assertEqual(manager.wait(UNITS_TIMEOUT_SECONDS), 0, "the worker manager drained its pods and exited")
        self.assertEqual([self.replicas(name) for name in ("capa", "capb")], [0, 0])
        self.assertIn(f"nothing from the parent for {FAULT_UNIT_TIMEOUT_SECONDS}s", self.manager_log(1))

    def test_a_hung_worker_manager_ages_its_liveness_file_and_the_next_one_sheds_its_idle_pods(self) -> None:
        """A worker manager that hangs stops touching its liveness file, and its pods drain after their unit timeout.

        In replica mode the drained pods keep their replica count, idle, until the next worker manager sheds them.
        That one finds the cluster without its name.
        """
        liveness_file = os.path.join(self.directory, "alive")
        self.create_deployments(pod_options=["--unit-timeout-seconds", str(FAULT_UNIT_TIMEOUT_SECONDS)])
        heartbeat = ["--heartbeat-interval-seconds", str(HEARTBEAT_INTERVAL_SECONDS)]
        hung = self.start_manager(600, "--liveness-file", liveness_file, *heartbeat)
        _run_tasks(self.scheduler_address, {"capA": 2, "capB": 1}, 1, self.recorder.port)
        replicas = {name: self.replicas(name) for name in ("capa", "capb")}
        self.assertTrue(self.liveness_probe_passes(liveness_file))

        self.pause(hung)
        _wait_for(lambda: not self.liveness_probe_passes(liveness_file), UNITS_TIMEOUT_SECONDS, "the probe to fail")
        _wait_for(lambda: not any(map(self.ready_replicas, replicas)), UNITS_TIMEOUT_SECONDS, "the pods to drain")
        self.assertEqual({name: self.replicas(name) for name in replicas}, replicas, "the idle pods keep their count")

        hung.kill()  # as Kubernetes does once the liveness probe fails
        hung.wait()
        self.start_manager(5, with_cluster=False)
        _wait_for(lambda: not self.pods(), UNITS_TIMEOUT_SECONDS, "the next worker manager to shed the idle pods")
        self.assertEqual([self.replicas(name) for name in replicas], [0, 0])
        self.assertIn(f"EKS cluster {CLUSTER!r} serves its API", self.manager_log(2))


if __name__ == "__main__":
    unittest.main()
