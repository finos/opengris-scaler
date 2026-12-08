import dataclasses
import json
import logging
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

import urllib3

from scaler.config.constants import WORKER_MANAGER_EKS_HTTP_TIMEOUT_SECONDS
from scaler.config.section.aws_eks_worker_manager import EKSUnitKind, EKSWorkerManagerConfig
from scaler.worker_manager.cloud.aws_eks.aws import AWSCredentials, create_token, describe_cluster

logger = logging.getLogger(__name__)

HTTP_UNAUTHORIZED = 401
HTTP_FORBIDDEN = 403
HTTP_ERRORS_FROM = 400


@dataclasses.dataclass(frozen=True)
class Permission:
    verb: str
    resource: str  # with its subresource after a slash, such as deployments/scale
    group: str = ""  # the core group

    def __str__(self) -> str:
        return f"{self.verb} {self.resource}" + (f" (group {self.group})" if self.group else "")


# What each unit kind calls in the namespace: reads by deployments.py, writes by fleet_controller.py.
REQUIRED_PERMISSIONS = {
    EKSUnitKind.replica: [
        Permission("list", "deployments", "apps"),
        Permission("patch", "deployments/scale", "apps"),
        Permission("delete", "pods"),
    ],
    EKSUnitKind.job: [
        Permission("list", "deployments", "apps"),
        Permission("list", "jobs", "batch"),
        Permission("create", "jobs", "batch"),
        Permission("delete", "pods"),
    ],
}


class KubernetesAPIError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"{status} {message}")
        self.status = status


def get_proxy(url: str, config: EKSWorkerManagerConfig) -> Optional[str]:
    """The proxy for `url`: https_proxy unless no_proxy names its host, each defaulting to its environment variable."""
    environment = urllib.request.getproxies_environment()
    proxy = config.https_proxy or environment.get("https")
    no_proxy = config.no_proxy if config.no_proxy is not None else environment.get("no", "")
    host = (urllib.parse.urlsplit(url).hostname or "").lower()
    if proxy is None or _bypasses_proxy(host, no_proxy):
        return None
    return proxy


def _bypasses_proxy(host: str, no_proxy: str) -> bool:
    """Whether no_proxy names `host`, as curl reads it: `*`, the host, or a domain that the host is in."""
    for entry in no_proxy.split(","):
        domain = entry.strip().lstrip(".").lower()
        if domain == "*" or (domain and (host == domain or host.endswith("." + domain))):
            return True
    return False


class KubernetesAPI:
    """Calls the API server of an EKS cluster with plain dictionaries, each call with a token made for it.

    The `kubernetes` package would drop the fields it does not know from a pod template that this copies into a Job.
    """

    def __init__(self, config: EKSWorkerManagerConfig) -> None:
        self._config = config
        self._credentials = AWSCredentials(config)

        session = self._credentials.get_session()
        eks_endpoint = session.client("eks").meta.endpoint_url
        eks_proxy = get_proxy(eks_endpoint, config)
        self._endpoint, certificate_authority = describe_cluster(
            session, config, {"https": eks_proxy} if eks_proxy is not None else {}
        )
        logger.info(f"EKS cluster {config.eks_cluster!r} serves its API at {self._endpoint}")

        timeout = urllib3.Timeout(total=WORKER_MANAGER_EKS_HTTP_TIMEOUT_SECONDS)
        proxy = get_proxy(self._endpoint, config)
        self._http: urllib3.PoolManager
        if proxy is None:
            self._http = urllib3.PoolManager(ca_cert_data=certificate_authority, retries=False, timeout=timeout)
        else:
            self._http = urllib3.ProxyManager(proxy, ca_cert_data=certificate_authority, retries=False, timeout=timeout)

    def request(
        self, method: str, path: str, body: Optional[Dict[str, Any]] = None, content_type: str = "application/json"
    ) -> Dict[str, Any]:
        """One call, and once more with new credentials if the cluster answered 401 or 403 to the first ones."""
        try:
            return self._request_once(method, path, body, content_type)
        except KubernetesAPIError as error:
            if error.status not in (HTTP_UNAUTHORIZED, HTTP_FORBIDDEN) or self._config.aws_credentials_command is None:
                raise
            logger.warning(
                f"the cluster answered {error.status} to {method} {path}: running aws_credentials_command again"
            )

        self._credentials.renew()
        return self._request_once(method, path, body, content_type)

    def _request_once(
        self, method: str, path: str, body: Optional[Dict[str, Any]], content_type: str
    ) -> Dict[str, Any]:
        token = create_token(self._credentials.get_session(), self._config.eks_cluster, self._config.aws_region)
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        encoded_body = None
        if body is not None:
            headers["Content-Type"] = content_type
            encoded_body = json.dumps(body).encode()

        response = self._http.request(method, self._endpoint + path, body=encoded_body, headers=headers)
        if response.status >= HTTP_ERRORS_FROM:
            raise KubernetesAPIError(response.status, _error_message(response.data))
        return json.loads(response.data) if response.data else {}


def _error_message(data: bytes) -> str:
    """The API server's message: its Status object says why, a proxy may answer with anything."""
    try:
        return str(json.loads(data)["message"])
    except (ValueError, KeyError, TypeError):
        return data[:200].decode(errors="replace")


def find_missing_permissions(api: KubernetesAPI, config: EKSWorkerManagerConfig) -> List[Permission]:
    """The permissions of REQUIRED_PERMISSIONS that the cluster denies this worker manager, as it answers each one.

    Kubernetes lets every identity ask what it may do, with a SelfSubjectAccessReview.
    """
    missing = []
    for permission in REQUIRED_PERMISSIONS[config.unit_kind]:
        resource, _, subresource = permission.resource.partition("/")
        attributes = {
            "namespace": config.namespace,
            "verb": permission.verb,
            "group": permission.group,
            "resource": resource,
            "subresource": subresource,
        }
        review = api.request(
            "POST",
            "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
            {
                "apiVersion": "authorization.k8s.io/v1",
                "kind": "SelfSubjectAccessReview",
                "spec": {"resourceAttributes": attributes},
            },
        )
        if not review.get("status", {}).get("allowed", False):
            missing.append(permission)
    return missing
