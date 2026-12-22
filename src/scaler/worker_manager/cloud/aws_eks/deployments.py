import copy
import dataclasses
from typing import Any, Callable, Dict, List, Tuple, TypeVar

from scaler.config.constants import NO_LIMIT, WORKER_MANAGER_EKS_JOB_TTL_SECONDS
from scaler.config.section.aws_eks_worker_manager import EKSUnitKind, EKSWorkerManagerConfig
from scaler.config.types.capability import CapabilitiesConfig
from scaler.utility.capability import FrozenCapabilities
from scaler.worker_manager.cloud.aws_eks.kubernetes_api import KubernetesAPI

NumberT = TypeVar("NumberT", int, float)

# Kubernetes fits <deployment>-<hash of up to 10>-<5 characters> in a 63-character pod name, cutting longer names
MAX_DEPLOYMENT_NAME_CHARACTERS = 46

# Every Job of a unit carries this label, whose value is the name of the Deployment it was made from.
DEPLOYMENT_LABEL = "scaler/deployment"


@dataclasses.dataclass(frozen=True)
class UnitDeployment:
    """A Deployment whose pods run units, as the last read found it.

    In job mode `replicas`, `pods` and `ready` all count the Jobs of the Deployment that have not finished.
    """

    name: str
    capabilities: FrozenCapabilities
    workers_per_unit: int
    max_units: int  # NO_LIMIT without the annotation
    scale_down_hysteresis_units: float
    pod_template: Dict[str, Any]
    replicas: int  # the count the Deployment asks for
    pods: int  # the pods that run and are not being deleted, a few more than `replicas` during a rolling update
    ready: int


def deployment_of_unit(unit_id: str) -> str:
    """The Deployment of a unit, whose id is its pod's name: <deployment>-<replica set or Job suffix>-<pod suffix>."""
    return unit_id.rsplit("-", 2)[0]


def read_deployments(
    api: KubernetesAPI, config: EKSWorkerManagerConfig
) -> Tuple[Dict[str, UnitDeployment], Dict[str, str]]:
    """The accepted Deployments of the namespace that carry the deployment annotation, by name.

    The second item maps the name of each refused Deployment to the reason.
    """
    annotation_key, annotation_value = config.deployment_annotation_key_and_value()
    namespace = config.namespace
    items = api.request("GET", f"/apis/apps/v1/namespaces/{namespace}/deployments")["items"]

    unfinished_jobs: Dict[str, int] = {}
    if config.unit_kind == EKSUnitKind.job:
        jobs = api.request("GET", f"/apis/batch/v1/namespaces/{namespace}/jobs?labelSelector={DEPLOYMENT_LABEL}")
        for job in jobs["items"]:
            if not _has_finished(job):
                name = job["metadata"]["labels"][DEPLOYMENT_LABEL]
                unfinished_jobs[name] = unfinished_jobs.get(name, 0) + 1

    deployments: Dict[str, UnitDeployment] = {}
    refused: Dict[str, str] = {}
    names_by_capabilities: Dict[FrozenCapabilities, str] = {}
    for item in sorted(items, key=lambda item: item["metadata"]["name"]):
        annotations = item["metadata"].get("annotations") or {}
        if annotations.get(annotation_key) != annotation_value:
            continue

        name = item["metadata"]["name"]
        try:
            deployment = _parse_deployment(item, annotations, config, unfinished_jobs.get(name, 0))
        except ValueError as error:
            refused[name] = str(error)
            continue

        # Each request goes to the first Deployment with its capabilities, so a second one would never scale.
        if deployment.capabilities in names_by_capabilities:
            refused[name] = f"it has the capabilities of Deployment {names_by_capabilities[deployment.capabilities]!r}"
            continue

        names_by_capabilities[deployment.capabilities] = name
        deployments[name] = deployment

    return deployments, refused


def build_job(deployment: UnitDeployment, namespace: str) -> Dict[str, Any]:
    """A Job that runs one unit: the Deployment's pod, restarted in place if it fails, deleted a while after it ends."""
    pod_template = copy.deepcopy(deployment.pod_template)
    pod_template["spec"]["restartPolicy"] = "OnFailure"  # a Deployment's pods restart Always, which a Job refuses
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "generateName": f"{deployment.name}-",
            "namespace": namespace,
            "labels": {DEPLOYMENT_LABEL: deployment.name},
        },
        "spec": {"ttlSecondsAfterFinished": WORKER_MANAGER_EKS_JOB_TTL_SECONDS, "template": pod_template},
    }


def _parse_deployment(
    item: Dict[str, Any], annotations: Dict[str, str], config: EKSWorkerManagerConfig, unfinished_jobs: int
) -> UnitDeployment:
    name = item["metadata"]["name"]
    if len(name) > MAX_DEPLOYMENT_NAME_CHARACTERS:
        raise ValueError(f"its name is longer than {MAX_DEPLOYMENT_NAME_CHARACTERS} characters")

    if config.workers_per_unit_annotation not in annotations:
        raise ValueError(f"it has no {config.workers_per_unit_annotation} annotation")
    workers_per_unit = _parse_number(annotations, config.workers_per_unit_annotation, int)
    if workers_per_unit < 1:
        raise ValueError(f"{config.workers_per_unit_annotation} must be at least 1")

    max_units = NO_LIMIT
    if config.max_units_annotation in annotations:
        max_units = _parse_number(annotations, config.max_units_annotation, int)
        if max_units < 0:
            raise ValueError(f"{config.max_units_annotation} must be at least 0")

    scale_down_hysteresis_units = _parse_number(annotations, config.scale_down_hysteresis_annotation, float, "0")
    if not 0 <= scale_down_hysteresis_units < 1:
        raise ValueError(f"{config.scale_down_hysteresis_annotation} must be at least 0 and below 1")

    capabilities = CapabilitiesConfig.from_string(annotations.get(config.capabilities_annotation, "")).capabilities

    pod_template = item["spec"]["template"]
    containers: List[Dict[str, Any]] = pod_template["spec"]["containers"]
    if config.unit_kind == EKSUnitKind.job:
        if item["spec"].get("replicas"):
            raise ValueError("it runs replicas, whose units would compete with those of its Jobs: scale it to 0")
        return UnitDeployment(
            name,
            capabilities,
            workers_per_unit,
            max_units,
            scale_down_hysteresis_units,
            pod_template,
            replicas=unfinished_jobs,
            pods=unfinished_jobs,
            ready=unfinished_jobs,
        )

    if not any("readinessProbe" in container for container in containers):
        raise ValueError("it has no readiness probe, so a unit that leaves cannot be told from one that serves")

    status = item.get("status", {})
    return UnitDeployment(
        name,
        capabilities,
        workers_per_unit,
        max_units,
        scale_down_hysteresis_units,
        pod_template,
        replicas=item["spec"].get("replicas", 0),
        pods=status.get("replicas", 0),
        ready=status.get("readyReplicas", 0),
    )


def _parse_number(annotations: Dict[str, str], key: str, kind: Callable[[str], NumberT], default: str = "") -> NumberT:
    try:
        return kind(annotations.get(key, default))
    except ValueError:
        raise ValueError(f"{key} must be a number, got {annotations.get(key)!r}")


def _has_finished(job: Dict[str, Any]) -> bool:
    conditions = job.get("status", {}).get("conditions") or []
    return any(c["type"] in ("Complete", "Failed") and c["status"] == "True" for c in conditions)
