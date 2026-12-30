import http.server
import json
import os
import sys
import tempfile
import threading
import unittest
from typing import Any, Dict, List, Optional, Tuple, Union
from unittest.mock import patch

import botocore.exceptions
import urllib3
from typing_extensions import override

from scaler.config.section.aws_eks_worker_manager import EKSUnitKind, EKSWorkerManagerConfig
from scaler.worker_manager.cloud.aws_eks.aws import TOKEN_PREFIX, AWSCredentials, describe_cluster
from scaler.worker_manager.cloud.aws_eks.kubernetes_api import (
    KubernetesAPI,
    KubernetesAPIError,
    Permission,
    find_missing_permissions,
    get_proxy,
)
from tests.worker_manager.cloud.aws_eks.fake_kubernetes import make_config
from tests.worker_manager.cloud.aws_eks.test_aws import CREDENTIALS_SCRIPT

HTTP_OK = 200
HTTP_CREATED = 201
HTTP_UNAUTHORIZED = 401
HTTP_NOT_FOUND = 404
HTTP_BAD_GATEWAY = 502
HTTP_FORBIDDEN = 403

Reply = Tuple[int, Union[Dict[str, Any], bytes]]


class _Server(http.server.ThreadingHTTPServer):
    """An API server that answers with scripted replies, and a proxy that refuses every CONNECT it records."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.replies: List[Reply] = []
        self.requests: List[Tuple[str, str, Dict[str, str], bytes]] = []

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}"


class _Handler(http.server.BaseHTTPRequestHandler):
    @property
    def _recorder(self) -> _Server:
        assert isinstance(self.server, _Server)
        return self.server

    def do_CONNECT(self) -> None:
        self._recorder.requests.append(("CONNECT", self.path, dict(self.headers), b""))
        self.send_response(HTTP_FORBIDDEN)
        self.end_headers()

    def _reply(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self._recorder.requests.append((self.command, self.path, dict(self.headers), body))
        status, payload = self._recorder.replies.pop(0)
        data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_PATCH = do_POST = do_DELETE = _reply

    @override
    def log_message(self, format: str, *args: Any) -> None:
        pass


class TestKubernetesAPI(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self.server = _Server()
        self.server_thread = threading.Thread(target=self.server.serve_forever)
        self.server_thread.start()
        self.directory = tempfile.TemporaryDirectory()
        self.counter = os.path.join(self.directory.name, "runs")
        script = os.path.join(self.directory.name, "credentials.py")
        with open(script, "w") as file:
            file.write(CREDENTIALS_SCRIPT)
        self.command = f"{sys.executable} {script} {self.counter} none ok"

    @override
    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.server_thread.join()
        self.directory.cleanup()

    def _api(self, config: EKSWorkerManagerConfig, endpoint: Optional[str] = None) -> KubernetesAPI:
        cluster = ("test-cluster", endpoint or self.server.url, "")
        with patch("scaler.worker_manager.cloud.aws_eks.kubernetes_api.describe_cluster", return_value=cluster):
            return KubernetesAPI(config)

    def _config(self, **fields: Any) -> EKSWorkerManagerConfig:
        config = make_config()
        config.aws_credentials_command = self.command
        for name, value in fields.items():
            setattr(config, name, value)
        return config

    def _command_runs(self) -> int:
        with open(self.counter) as counter:
            return len(counter.readlines())

    def test_a_request_carries_a_fresh_token_and_its_body(self) -> None:
        api = self._api(self._config())
        self.server.replies = [(HTTP_OK, {"kind": "Scale"})]
        body = {"spec": {"replicas": 2}}
        self.assertEqual(api.request("PATCH", "/scale", body, "application/merge-patch+json"), {"kind": "Scale"})

        ((_, path, headers, sent),) = self.server.requests
        self.assertEqual((path, json.loads(sent)), ("/scale", body))
        self.assertEqual(headers["Content-Type"], "application/merge-patch+json")
        self.assertTrue(headers["Authorization"].startswith(f"Bearer {TOKEN_PREFIX}"))

    def test_refused_credentials_run_the_command_again_once(self) -> None:
        api = self._api(self._config())
        self.server.replies = [(HTTP_UNAUTHORIZED, {"message": "Unauthorized"}), (HTTP_OK, {"items": []})]
        self.assertEqual(api.request("GET", "/deployments"), {"items": []})
        self.assertEqual(self._command_runs(), 2)

        self.server.replies = [(HTTP_FORBIDDEN, {"message": "Forbidden"}), (HTTP_OK, {"items": []})]
        self.assertEqual(api.request("GET", "/deployments"), {"items": []})
        self.assertEqual(self._command_runs(), 3)

        self.server.replies = [(HTTP_UNAUTHORIZED, {"message": "Unauthorized"})] * 2
        with self.assertRaisesRegex(KubernetesAPIError, "401 Unauthorized"):
            api.request("GET", "/deployments")
        self.assertEqual(self._command_runs(), 4)

    def test_the_missing_permissions_are_those_the_cluster_denies(self) -> None:
        config = self._config(unit_kind=EKSUnitKind.job)
        api = self._api(config)
        allowed, denied = (HTTP_CREATED, {"status": {"allowed": True}}), (HTTP_CREATED, {"status": {"allowed": False}})
        self.server.replies = [allowed, denied, allowed, denied]
        self.assertEqual(
            find_missing_permissions(api, config), [Permission("list", "jobs", "batch"), Permission("delete", "pods")]
        )

        reviews = [json.loads(body) for _, _, _, body in self.server.requests]
        self.assertEqual(
            {request[1] for request in self.server.requests}, {"/apis/authorization.k8s.io/v1/selfsubjectaccessreviews"}
        )
        self.assertEqual(reviews[0]["kind"], "SelfSubjectAccessReview")
        self.assertEqual(
            [review["spec"]["resourceAttributes"] for review in reviews],
            [
                {"namespace": "default", "verb": "list", "group": "apps", "resource": "deployments", "subresource": ""},
                {"namespace": "default", "verb": "list", "group": "batch", "resource": "jobs", "subresource": ""},
                {"namespace": "default", "verb": "create", "group": "batch", "resource": "jobs", "subresource": ""},
                {"namespace": "default", "verb": "delete", "group": "", "resource": "pods", "subresource": ""},
            ],
        )

    def test_a_replica_worker_manager_needs_to_scale_deployments(self) -> None:
        config = self._config()
        api = self._api(config)
        self.server.replies = [(HTTP_CREATED, {"status": {"allowed": False}})] * 3
        self.assertEqual(
            [str(permission) for permission in find_missing_permissions(api, config)],
            ["list deployments (group apps)", "patch deployments/scale (group apps)", "delete pods"],
        )
        scale = json.loads(self.server.requests[1][3])["spec"]["resourceAttributes"]
        self.assertEqual((scale["resource"], scale["subresource"]), ("deployments", "scale"))

    def test_an_error_carries_the_message_of_the_api_server(self) -> None:
        api = self._api(self._config())
        self.server.replies = [
            (HTTP_NOT_FOUND, {"kind": "Status", "message": 'deployments.apps "cpu" not found'}),
            (HTTP_BAD_GATEWAY, b"<html>proxy error</html>"),
        ]
        with self.assertRaises(KubernetesAPIError) as not_found:
            api.request("GET", "/deployments/cpu")
        self.assertEqual(not_found.exception.status, HTTP_NOT_FOUND)
        self.assertEqual(str(not_found.exception), '404 deployments.apps "cpu" not found')
        with self.assertRaisesRegex(KubernetesAPIError, "502 <html>proxy error</html>"):
            api.request("GET", "/deployments")

    def test_the_api_server_is_reached_through_https_proxy_unless_no_proxy_names_it(self) -> None:
        api = self._api(self._config(https_proxy=self.server.url), endpoint="https://api.cluster.example")
        with self.assertRaises(urllib3.exceptions.ProxyError):
            api.request("GET", "/deployments")
        self.assertEqual(self.server.requests[0][:2], ("CONNECT", "api.cluster.example:443"))

        config = self._config(https_proxy=self.server.url, no_proxy="cluster.example,127.0.0.1")
        api = self._api(config, endpoint="https://127.0.0.1:1")  # nothing listens on port 1
        with self.assertRaises(urllib3.exceptions.HTTPError):
            api.request("GET", "/deployments")
        self.assertEqual(len(self.server.requests), 1, "a host that no_proxy names is reached directly")

    def test_aws_is_reached_through_https_proxy(self) -> None:
        config = self._config(https_proxy=self.server.url)
        session = AWSCredentials(config).get_session()
        with self.assertRaises(botocore.exceptions.ProxyConnectionError):
            describe_cluster(session, config, {"https": self.server.url})
        self.assertEqual(self.server.requests[0][:2], ("CONNECT", "eks.us-east-1.amazonaws.com:443"))


class TestGetProxy(unittest.TestCase):
    def test_the_config_overrides_the_environment(self) -> None:
        environment = {"HTTPS_PROXY": "http://environment:3128", "NO_PROXY": "internal"}
        with patch.dict(os.environ, environment, clear=True):
            self.assertEqual(get_proxy("https://api.internal", make_config()), None)
            self.assertEqual(get_proxy("https://api.example", make_config()), "http://environment:3128")

            config = make_config()
            config.https_proxy, config.no_proxy = "http://config:3128", ""
            self.assertEqual(get_proxy("https://api.internal", config), "http://config:3128")

    def test_no_proxy_names_hosts_and_the_domains_they_are_in(self) -> None:
        config = make_config()
        config.https_proxy, config.no_proxy = "http://proxy:3128", "exact.host, .Example.COM ,10.0.0.1"
        bypassed = ["https://exact.host", "https://example.com", "https://a.b.example.com:443", "https://10.0.0.1"]
        proxied = ["https://other.host", "https://notexample.com", "https://exact.host.evil", "https://10.0.0.10"]
        for url in bypassed:
            self.assertIsNone(get_proxy(url, config), url)
        for url in proxied:
            self.assertEqual(get_proxy(url, config), "http://proxy:3128", url)

        config.no_proxy = "*"
        self.assertIsNone(get_proxy("https://anything", config))
