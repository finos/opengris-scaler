import copy
from typing import Any, Dict, List, Optional, Set, Tuple

from typing_extensions import override

from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import NO_LIMIT
from scaler.config.section.aws_eks_worker_manager import EKSUnitKind, EKSWorkerManagerConfig
from scaler.config.types.address import AddressConfig
from scaler.utility.identifiers import WorkerManagerID
from scaler.worker_manager.cloud.aws_eks.kubernetes_api import KubernetesAPI, KubernetesAPIError

ANNOTATION_KEY = "scaler/worker-manager"
ANNOTATION_VALUE = "eks-test"
WORKERS_PER_UNIT = 2
POD_TEMPLATE_HASH = "5d4f8b7c9d"
HTTP_NOT_FOUND = 404
HTTP_SERVICE_UNAVAILABLE = 503


def make_config(
    unit_kind: EKSUnitKind = EKSUnitKind.replica,
    max_task_concurrency: int = NO_LIMIT,
    scale_down_cooldown_seconds: float = 0,
) -> EKSWorkerManagerConfig:
    return EKSWorkerManagerConfig(
        worker_manager_config=WorkerManagerConfig(
            scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:1"),
            worker_manager_id=WorkerManagerID(b"eks-test"),
            children_address=AddressConfig.from_string("tcp://0.0.0.0:2"),
            max_task_concurrency=max_task_concurrency,
            scale_down_cooldown_seconds=scale_down_cooldown_seconds,
        ),
        eks_cluster="test-cluster",
        deployment_annotation=f"{ANNOTATION_KEY}={ANNOTATION_VALUE}",
        unit_kind=unit_kind,
    )


def replica_pod(deployment: str, suffix: str) -> str:
    """The name Kubernetes gives a replica of a Deployment: <deployment>-<template hash>-<5 characters>."""
    return f"{deployment}-{POD_TEMPLATE_HASH}-{suffix}"


def make_deployment(
    name: str,
    replicas: int,
    workers_per_unit: Optional[str] = str(WORKERS_PER_UNIT),
    capabilities: Optional[str] = None,
    hysteresis: Optional[str] = None,
    max_units: Optional[str] = None,
    readiness_probe: bool = True,
    annotation_value: str = ANNOTATION_VALUE,
) -> Dict[str, Any]:
    annotations = {ANNOTATION_KEY: annotation_value}
    if workers_per_unit is not None:
        annotations["scaler/workers-per-unit"] = workers_per_unit
    if capabilities is not None:
        annotations["scaler/capabilities"] = capabilities
    if hysteresis is not None:
        annotations["scaler/scale-down-hysteresis-units"] = hysteresis
    if max_units is not None:
        annotations["scaler/max-units"] = max_units

    container: Dict[str, Any] = {"name": "unit", "image": "scaler"}
    if readiness_probe:
        container["readinessProbe"] = {"exec": {"command": ["test", "-f", "/tmp/ready"]}}
    return {
        "metadata": {"name": name, "annotations": annotations},
        "spec": {"replicas": replicas, "template": {"spec": {"restartPolicy": "Always", "containers": [container]}}},
        "status": {"replicas": replicas, "readyReplicas": replicas},
    }


class FakeKubernetes(KubernetesAPI):
    """The API server of one namespace. The test plays Kubernetes: it sets how many pods run and how many are ready."""

    def __init__(self) -> None:  # without KubernetesAPI.__init__, which asks AWS for the cluster
        self.deployments: Dict[str, Dict[str, Any]] = {}
        self.jobs: Dict[str, Dict[str, Any]] = {}
        self.pods: Set[str] = set()  # the pods a DELETE finds
        self.requests: List[Tuple[str, str]] = []
        self.delete_options: Dict[str, Dict[str, Any]] = {}  # the body of each DELETE, by path
        self.fail_reads = False
        self.failing_paths: Set[str] = set()  # paths whose requests fail as if the API server refused them

    def add_deployment(self, name: str, replicas: int, **kwargs: Any) -> None:
        self.deployments[name] = make_deployment(name, replicas, **kwargs)

    def set_pods(self, name: str, pods: int, ready: int) -> None:
        status = self.deployments[name]["status"]
        status["replicas"] = pods
        status["readyReplicas"] = ready

    def replicas(self, name: str) -> int:
        return self.deployments[name]["spec"]["replicas"]

    def finish_job(self, name: str) -> None:
        self.jobs[name]["status"] = {"conditions": [{"type": "Complete", "status": "True"}]}

    def writes(self) -> List[Tuple[str, str]]:
        return [request for request in self.requests if request[0] != "GET"]

    @override
    def request(
        self, method: str, path: str, body: Optional[Dict[str, Any]] = None, content_type: str = "application/json"
    ) -> Dict[str, Any]:
        self.requests.append((method, path))
        if path in self.failing_paths:
            raise KubernetesAPIError(HTTP_SERVICE_UNAVAILABLE, f"{path!r} fails")
        if method == "GET" and path.endswith("/deployments"):
            if self.fail_reads:
                raise KubernetesAPIError(HTTP_SERVICE_UNAVAILABLE, "the API server is restarting")
            return {"items": copy.deepcopy(list(self.deployments.values()))}
        if method == "GET":
            return {"items": copy.deepcopy(list(self.jobs.values()))}

        assert body is not None
        if method == "PATCH":
            assert content_type == "application/merge-patch+json"
            self.deployments[path.split("/")[-2]]["spec"]["replicas"] = body["spec"]["replicas"]
            return {}
        if method == "POST":
            job = copy.deepcopy(body)
            job["metadata"]["name"] = f"{body['metadata']['generateName']}{len(self.jobs):05d}"
            self.jobs[job["metadata"]["name"]] = job
            return job

        self.delete_options[path] = body
        name = path.rsplit("/", 1)[-1]
        if name not in self.pods and name not in self.jobs:
            raise KubernetesAPIError(HTTP_NOT_FOUND, f"{name!r} not found")
        self.pods.discard(name)
        self.jobs.pop(name, None)
        return {}
