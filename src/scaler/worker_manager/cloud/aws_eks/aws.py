import base64
import datetime
import json
import logging
import subprocess
from typing import Dict, Optional, Tuple

import boto3
import botocore.client
import botocore.config
from botocore.compat import compat_shell_split
from botocore.model import ServiceId
from botocore.signers import RequestSigner

from scaler.config.constants import (
    WORKER_MANAGER_EKS_CREDENTIALS_COMMAND_TIMEOUT_SECONDS,
    WORKER_MANAGER_EKS_CREDENTIALS_REFRESH_MARGIN_SECONDS,
)
from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig

logger = logging.getLogger(__name__)

# An EKS token is a presigned STS GetCallerIdentity URL that names the cluster: making one needs no network call.
TOKEN_PREFIX = "k8s-aws-v1."
TOKEN_CLUSTER_HEADER = "x-k8s-aws-id"
TOKEN_EXPIRY_SECONDS = 60
_STS_SERVICE_ID = ServiceId("STS")


class AWSCredentials:
    """The AWS credentials of the worker manager: the key of its config, the output of its command, or boto3's own.

    boto3 finds its own credentials in the environment, a profile, or the role of the pod or instance, and renews them.
    The command runs again before its credentials expire, and when the cluster answers 401 or 403.
    """

    def __init__(self, config: EKSWorkerManagerConfig) -> None:
        self._config = config
        self._session: Optional[boto3.Session] = None
        self._expires_at: Optional[datetime.datetime] = None  # only for the credentials of the command

    def get_session(self) -> boto3.Session:
        if self._session is None or self._expire_soon():
            self._session = self._create_session()
        return self._session

    def renew(self) -> None:
        """The cluster answered 401 or 403: the next session gets new credentials from the command."""
        if self._config.aws_credentials_command is not None:
            self._session = None

    def _expire_soon(self) -> bool:
        if self._expires_at is None:
            return False
        margin = datetime.timedelta(seconds=WORKER_MANAGER_EKS_CREDENTIALS_REFRESH_MARGIN_SECONDS)
        return datetime.datetime.now(datetime.timezone.utc) + margin >= self._expires_at

    def _create_session(self) -> boto3.Session:
        config = self._config
        if config.aws_credentials_command is not None:
            access_key_id, secret_access_key, session_token, self._expires_at = _run_credentials_command(
                config.aws_credentials_command
            )
            return boto3.Session(
                aws_access_key_id=access_key_id,
                aws_secret_access_key=secret_access_key,
                aws_session_token=session_token,
                region_name=config.aws_region,
            )

        return boto3.Session(
            aws_access_key_id=config.aws_access_key_id,
            aws_secret_access_key=config.aws_secret_access_key,
            aws_session_token=config.aws_session_token,
            region_name=config.aws_region,
        )


def describe_cluster(
    session: boto3.Session, config: EKSWorkerManagerConfig, proxies: Dict[str, str]
) -> Tuple[str, str, str]:
    """The cluster's name, the address of its API server, and its certificate authority in PEM.

    Without eks_cluster, the cluster is the only one of the region.
    """
    client = session.client("eks", config=botocore.config.Config(proxies=proxies))
    name = config.eks_cluster if config.eks_cluster is not None else _find_the_only_cluster(client, config.aws_region)
    cluster = client.describe_cluster(name=name)["cluster"]
    return name, cluster["endpoint"], base64.b64decode(cluster["certificateAuthority"]["data"]).decode()


def _find_the_only_cluster(client: botocore.client.BaseClient, region: str) -> str:
    names = [name for page in client.get_paginator("list_clusters").paginate() for name in page["clusters"]]
    if len(names) != 1:
        raise ValueError(f"eks_cluster is not set, and region {region!r} has {len(names)} EKS clusters, not 1: {names}")
    return names[0]


def create_token(session: boto3.Session, cluster: str, region: str) -> str:
    """A bearer token for the API server of `cluster`, as `aws eks get-token` prints it."""
    credentials = session.get_credentials()
    if credentials is None:
        raise RuntimeError("boto3 found no AWS credentials: set the key, aws_credentials_command, or a role")

    sts_endpoint = session.client("sts", region_name=region).meta.endpoint_url  # also outside the aws partition
    signer = RequestSigner(_STS_SERVICE_ID, region, "sts", "v4", credentials, session.events)
    url = signer.generate_presigned_url(
        {
            "method": "GET",
            "url": f"{sts_endpoint}/?Action=GetCallerIdentity&Version=2011-06-15",
            "body": {},
            "headers": {TOKEN_CLUSTER_HEADER: cluster},
            "context": {},
        },
        region_name=region,
        expires_in=TOKEN_EXPIRY_SECONDS,
        operation_name="",
    )
    return TOKEN_PREFIX + base64.urlsafe_b64encode(url.encode()).decode().rstrip("=")


def _run_credentials_command(command: str) -> Tuple[str, str, Optional[str], Optional[datetime.datetime]]:
    """Run the command, and read its output in the credential_process format of the AWS CLI."""
    try:
        completed = subprocess.run(
            compat_shell_split(command),  # the AWS CLI's split of credential_process: keeps Windows paths
            capture_output=True,
            text=True,
            timeout=WORKER_MANAGER_EKS_CREDENTIALS_COMMAND_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError(
            f"aws_credentials_command did not finish in {WORKER_MANAGER_EKS_CREDENTIALS_COMMAND_TIMEOUT_SECONDS}s"
        )
    if completed.returncode != 0:
        raise RuntimeError(f"aws_credentials_command exited with {completed.returncode}: {completed.stderr.strip()}")

    try:
        output = json.loads(completed.stdout)
        access_key_id, secret_access_key = output["AccessKeyId"], output["SecretAccessKey"]
    except (ValueError, KeyError, TypeError):
        raise RuntimeError("aws_credentials_command must print JSON with AccessKeyId and SecretAccessKey")

    expires_at = None
    if output.get("Expiration") is not None:
        expires_at = datetime.datetime.fromisoformat(output["Expiration"])
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=datetime.timezone.utc)
    logger.info(f"aws_credentials_command gave AWS credentials that expire at {expires_at or 'no set time'}")
    return access_key_id, secret_access_key, output.get("SessionToken"), expires_at
