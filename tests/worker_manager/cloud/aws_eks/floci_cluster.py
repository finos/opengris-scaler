"""An EKS cluster in floci, the AWS emulator, for ``tests/worker_manager/cloud/aws_eks/test_cluster.py``.

floci runs each EKS cluster as a k3s container on the host's Docker.
Run as ``python -m tests.worker_manager.cloud.aws_eks.floci_cluster <command> ...``:

- ``up <cluster> <directory>``: creates an IAM user with an access key and the cluster, and waits until it is ACTIVE.
  Into the directory it writes an admin kubeconfig (``kubeconfig``) and the access key (``access-key.json``).
  It also writes the address of this host from the pods (``host-address``).
  The cluster takes EKS tokens signed with that key.
- ``load-image <cluster> <image>``: copies a local Docker image into the cluster's containerd.
- ``down <cluster>``: deletes the cluster.

``FLOCI_ENDPOINT`` is floci's address, http://localhost:4566 by default.
``DOCKER`` is the Docker command, ``docker`` by default.

This is not a test module itself, and is named so that test discovery skips it.
"""

import json
import os
import shlex
import subprocess
import sys
import time

import boto3

FLOCI_ENDPOINT = os.environ.get("FLOCI_ENDPOINT", "http://localhost:4566")
DOCKER = shlex.split(os.environ.get("DOCKER", "docker"))
REGION = "us-east-1"
ROLE_ARN = "arn:aws:iam::000000000000:role/scaler-eks-cluster"
IAM_USER = "scaler-eks-e2e"

CLUSTER_ACTIVE_TIMEOUT_SECONDS = 300
POLL_INTERVAL_SECONDS = 2


def _floci_client(service: str) -> "boto3.client":
    # floci takes any credentials for its own API.
    return boto3.client(
        service, endpoint_url=FLOCI_ENDPOINT, region_name=REGION, aws_access_key_id="test", aws_secret_access_key="test"
    )


def _k3s_container(cluster: str) -> str:
    return f"floci-aws-eks-{cluster}"


def _docker(*args: str, stdin: bytes = b"") -> bytes:
    completed = subprocess.run([*DOCKER, *args], input=stdin, capture_output=True, check=False)
    if completed.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed: {completed.stderr.decode()}")
    return completed.stdout


def up(cluster: str, directory: str) -> None:
    os.makedirs(directory, exist_ok=True)

    iam = _floci_client("iam")
    iam.create_user(UserName=IAM_USER)
    key = iam.create_access_key(UserName=IAM_USER)["AccessKey"]
    with open(os.path.join(directory, "access-key.json"), "w") as key_file:
        json.dump({"id": key["AccessKeyId"], "secret": key["SecretAccessKey"]}, key_file)

    eks = _floci_client("eks")
    eks.create_cluster(name=cluster, roleArn=ROLE_ARN, resourcesVpcConfig={"subnetIds": []})
    deadline = time.monotonic() + CLUSTER_ACTIVE_TIMEOUT_SECONDS
    while True:
        description = eks.describe_cluster(name=cluster)["cluster"]
        if description["status"] == "ACTIVE":
            break
        if time.monotonic() > deadline:
            status = description["status"]
            raise TimeoutError(f"cluster {cluster!r} is {status} after {CLUSTER_ACTIVE_TIMEOUT_SECONDS}s")
        time.sleep(POLL_INTERVAL_SECONDS)

    # k3s's own admin kubeconfig authenticates with a client certificate, which does not expire during the tests.
    kubeconfig_path = os.path.join(directory, "kubeconfig")
    with open(kubeconfig_path, "wb") as kubeconfig:
        kubeconfig.write(_docker("exec", _k3s_container(cluster), "cat", "/etc/rancher/k3s/k3s.yaml"))
    # kubectl turns the YAML into JSON, which it also reads: this harness needs no YAML parser.
    view = ["kubectl", "--kubeconfig", kubeconfig_path, "config", "view", "--raw", "--output", "json"]
    admin = json.loads(subprocess.run(view, capture_output=True, check=True).stdout)
    for entry in admin["clusters"]:
        entry["cluster"]["server"] = description["endpoint"]
    with open(kubeconfig_path, "w") as kubeconfig:
        json.dump(admin, kubeconfig)

    # The pods reach this host at the gateway of the k3s container's network.
    networks = json.loads(_docker("inspect", _k3s_container(cluster), "--format", "{{json .NetworkSettings.Networks}}"))
    gateway = next(network["Gateway"] for network in networks.values() if network.get("Gateway"))
    with open(os.path.join(directory, "host-address"), "w") as host_address:
        host_address.write(gateway)
    print(f"cluster {cluster!r} is ACTIVE at {description['endpoint']}, pods reach this host at {gateway}")


def load_image(cluster: str, image: str) -> None:
    archive = _docker("save", image)
    _docker(
        "exec", "-i", _k3s_container(cluster), "ctr", "--namespace", "k8s.io", "images", "import", "-", stdin=archive
    )
    print(f"loaded {image} into cluster {cluster!r}")


def down(cluster: str) -> None:
    _floci_client("eks").delete_cluster(name=cluster)


if __name__ == "__main__":
    command, cluster, *arguments = sys.argv[1:]
    if command == "up":
        up(cluster, *arguments)
    elif command == "load-image":
        load_image(cluster, *arguments)
    elif command == "down":
        down(cluster)
    else:
        raise SystemExit(f"unknown command {command!r}")
