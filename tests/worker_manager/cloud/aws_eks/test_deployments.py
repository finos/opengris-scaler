import unittest
from typing import Any, Dict

from typing_extensions import override

from scaler.config.constants import NO_LIMIT
from scaler.config.section.aws_eks_worker_manager import EKSUnitKind
from scaler.worker_manager.cloud.aws_eks.deployments import (
    DEPLOYMENT_LABEL,
    MAX_DEPLOYMENT_NAME_CHARACTERS,
    build_job,
    deployment_of_unit,
    read_deployments,
)
from tests.worker_manager.cloud.aws_eks.fake_kubernetes import (
    WORKERS_PER_UNIT,
    FakeKubernetes,
    make_config,
    make_deployment,
    replica_pod,
)


class TestReadDeployments(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self.api = FakeKubernetes()

    def test_only_the_deployments_with_the_annotation_value_run_units(self) -> None:
        self.api.add_deployment("ours", replicas=1, capabilities="gpu")
        self.api.add_deployment("capped", replicas=0, capabilities="memory", max_units="3")
        self.api.add_deployment("another-manager", replicas=1, annotation_value="other")
        self.api.deployments["unrelated"] = make_deployment("unrelated", replicas=1)
        del self.api.deployments["unrelated"]["metadata"]["annotations"]

        deployments, refused = read_deployments(self.api, make_config())
        self.assertEqual(list(deployments), ["capped", "ours"])
        self.assertEqual(refused, {})
        self.assertEqual((deployments["ours"].max_units, deployments["capped"].max_units), (NO_LIMIT, 3))
        ours = deployments["ours"]
        self.assertEqual(ours.capabilities, {"gpu"})
        self.assertEqual((ours.workers_per_unit, ours.scale_down_hysteresis_units), (WORKERS_PER_UNIT, 0))
        self.assertEqual((ours.replicas, ours.pods, ours.ready), (1, 1, 1))

    def test_a_deployment_that_cannot_run_units_is_refused_with_the_reason(self) -> None:
        too_long = "d" * (MAX_DEPLOYMENT_NAME_CHARACTERS + 1)
        self.api.add_deployment(too_long, replicas=0)
        self.api.add_deployment("no-size", replicas=0, workers_per_unit=None)
        self.api.add_deployment("zero-size", replicas=0, workers_per_unit="0")
        self.api.add_deployment("word-size", replicas=0, workers_per_unit="two")
        self.api.add_deployment("whole-hysteresis", replicas=0, hysteresis="1")
        self.api.add_deployment("no-probe", replicas=0, readiness_probe=False)
        self.api.add_deployment("negative-cap", replicas=0, max_units="-1")
        self.api.add_deployment("word-cap", replicas=0, max_units="ten")
        self.api.add_deployment("bad-capability", replicas=0, capabilities="gpu/a100")

        deployments, refused = read_deployments(self.api, make_config())
        self.assertEqual(deployments, {})
        self.assertIn(f"longer than {MAX_DEPLOYMENT_NAME_CHARACTERS}", refused[too_long])
        self.assertIn("no scaler/workers-per-unit annotation", refused["no-size"])
        self.assertIn("at least 1", refused["zero-size"])
        self.assertIn("must be a number, got 'two'", refused["word-size"])
        self.assertIn("below 1", refused["whole-hysteresis"])
        self.assertIn("no readiness probe", refused["no-probe"])
        self.assertIn("scaler/max-units must be at least 0", refused["negative-cap"])
        self.assertIn("scaler/max-units must be a number, got 'ten'", refused["word-cap"])
        self.assertIn("Invalid capability name 'gpu/a100'", refused["bad-capability"])

    def test_a_second_deployment_with_the_same_capabilities_is_refused(self) -> None:
        """A second Deployment with the same capabilities would never get a request, whatever their order."""
        self.api.add_deployment("a", replicas=0, capabilities="gpu,linux")
        self.api.add_deployment("b", replicas=0, capabilities="linux,gpu")

        deployments, refused = read_deployments(self.api, make_config())
        self.assertEqual(list(deployments), ["a"])
        self.assertEqual(refused, {"b": "it has the capabilities of Deployment 'a'"})

    def test_job_mode_counts_the_unfinished_jobs_and_refuses_running_replicas(self) -> None:
        self.api.add_deployment("jobs", replicas=0, readiness_probe=False)
        self.api.add_deployment("replicas", replicas=1, capabilities="gpu")
        for _ in range(3):
            self.api.request("POST", "/apis/batch/v1/namespaces/default/jobs", build_job_body("jobs"))
        self.api.finish_job("jobs-00000")

        deployments, refused = read_deployments(self.api, make_config(unit_kind=EKSUnitKind.job))
        self.assertEqual((deployments["jobs"].replicas, deployments["jobs"].pods, deployments["jobs"].ready), (2, 2, 2))
        self.assertIn("scale it to 0", refused["replicas"])


class TestUnits(unittest.TestCase):
    def test_a_job_runs_the_pod_of_its_deployment(self) -> None:
        api = FakeKubernetes()
        api.add_deployment("cpu", replicas=0)
        deployments, _ = read_deployments(api, make_config(unit_kind=EKSUnitKind.job))

        job = build_job(deployments["cpu"], "scaler")
        self.assertEqual(job["metadata"]["generateName"], "cpu-")
        self.assertEqual(job["metadata"]["namespace"], "scaler")
        self.assertEqual(job["metadata"]["labels"], {DEPLOYMENT_LABEL: "cpu"})
        self.assertEqual(job["spec"]["template"]["spec"]["restartPolicy"], "OnFailure")
        deployment_pod_spec = api.deployments["cpu"]["spec"]["template"]["spec"]
        self.assertEqual(job["spec"]["template"]["spec"]["containers"], deployment_pod_spec["containers"])
        self.assertEqual(deployments["cpu"].pod_template["spec"]["restartPolicy"], "Always", "the template is a copy")

    def test_a_unit_id_names_its_deployment(self) -> None:
        longest = "d" * MAX_DEPLOYMENT_NAME_CHARACTERS
        self.assertEqual(deployment_of_unit(replica_pod(longest, "abcde")), longest)
        self.assertEqual(len(replica_pod(longest, "abcde")), 63, "the longest name a pod may have")
        self.assertEqual(deployment_of_unit("my-app-x7k2p-abcde"), "my-app")


def build_job_body(deployment: str) -> Dict[str, Any]:
    """A Job of `deployment` as the worker manager posts it."""
    return {"metadata": {"generateName": f"{deployment}-", "labels": {DEPLOYMENT_LABEL: deployment}}, "spec": {}}
