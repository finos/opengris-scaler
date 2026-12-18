import base64
import datetime
import os
import sys
import tempfile
import unittest
import urllib.parse
from typing import Optional, Tuple
from unittest.mock import patch

import boto3
from botocore.stub import Stubber
from typing_extensions import override

from scaler.config.constants import WORKER_MANAGER_EKS_CREDENTIALS_REFRESH_MARGIN_SECONDS
from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig
from scaler.worker_manager.cloud.aws_eks.aws import (
    TOKEN_CLUSTER_HEADER,
    TOKEN_EXPIRY_SECONDS,
    TOKEN_PREFIX,
    AWSCredentials,
    _run_credentials_command,
    create_token,
    describe_cluster,
)
from tests.worker_manager.cloud.aws_eks.fake_kubernetes import make_config

# Prints credentials in the credential_process format, counts its runs in a file, and fails when told to.
CREDENTIALS_SCRIPT = """
import json, sys
counter_path, expiration, output = sys.argv[1], sys.argv[2], sys.argv[3]
with open(counter_path, "a") as counter:
    counter.write("run\\n")
if output == "fail":
    sys.stderr.write("vault: permission denied\\n")
    sys.exit(3)
if output == "garbage":
    print("not json")
    sys.exit(0)
credentials = {"Version": 1, "AccessKeyId": "AKIATEST", "SecretAccessKey": "secret", "SessionToken": "token"}
if expiration != "none":
    credentials["Expiration"] = expiration
print(json.dumps(credentials))
"""


class TestToken(unittest.TestCase):
    def test_a_token_is_a_presigned_get_caller_identity_for_the_cluster(self) -> None:
        session = boto3.Session(aws_access_key_id="AKIATEST", aws_secret_access_key="secret", region_name="eu-west-1")
        token = create_token(session, "my-cluster", "eu-west-1")

        self.assertTrue(token.startswith(TOKEN_PREFIX))
        encoded = token[len(TOKEN_PREFIX) :]
        url = urllib.parse.urlsplit(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)).decode())
        query = urllib.parse.parse_qs(url.query)
        self.assertEqual(url.netloc, "sts.eu-west-1.amazonaws.com")
        self.assertEqual(query["Action"], ["GetCallerIdentity"])
        self.assertEqual(query["X-Amz-Expires"], [str(TOKEN_EXPIRY_SECONDS)])
        self.assertEqual(query["X-Amz-SignedHeaders"], [f"host;{TOKEN_CLUSTER_HEADER}"])
        self.assertTrue(query["X-Amz-Credential"][0].startswith("AKIATEST/"))
        self.assertIn("X-Amz-Signature", query)

    def test_a_token_names_the_sts_host_of_the_region_partition(self) -> None:
        session = boto3.Session(aws_access_key_id="AKIATEST", aws_secret_access_key="secret", region_name="cn-north-1")
        encoded = create_token(session, "my-cluster", "cn-north-1")[len(TOKEN_PREFIX) :]
        url = urllib.parse.urlsplit(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)).decode())
        self.assertEqual(url.netloc, "sts.cn-north-1.amazonaws.com.cn")


class TestDescribeCluster(unittest.TestCase):
    CERTIFICATE_AUTHORITY = "-----BEGIN CERTIFICATE-----"

    @override
    def setUp(self) -> None:
        self.session = boto3.Session(
            aws_access_key_id="AKIATEST", aws_secret_access_key="secret", region_name="us-east-1"
        )
        self.client = self.session.client("eks")
        self.stubber = Stubber(self.client)
        self.config = make_config()

    def _describe(self) -> Tuple[str, str, str]:
        with self.stubber, patch.object(self.session, "client", return_value=self.client):
            return describe_cluster(self.session, self.config, {})

    def _add_cluster(self, name: str) -> None:
        data = base64.b64encode(self.CERTIFICATE_AUTHORITY.encode()).decode()
        cluster = {"name": name, "endpoint": "https://api", "certificateAuthority": {"data": data}}
        self.stubber.add_response("describe_cluster", {"cluster": cluster}, {"name": name})

    def test_a_named_cluster_is_described_without_a_list(self) -> None:
        self.config.eks_cluster = "named"
        self._add_cluster("named")
        self.assertEqual(self._describe(), ("named", "https://api", self.CERTIFICATE_AUTHORITY))
        self.stubber.assert_no_pending_responses()

    def test_without_a_name_the_only_cluster_of_the_region_is_used(self) -> None:
        self.config.eks_cluster = None
        self.stubber.add_response("list_clusters", {"clusters": [], "nextToken": "page-2"}, {})
        self.stubber.add_response("list_clusters", {"clusters": ["only"]}, {"nextToken": "page-2"})
        self._add_cluster("only")
        self.assertEqual(self._describe(), ("only", "https://api", self.CERTIFICATE_AUTHORITY))
        self.stubber.assert_no_pending_responses()

    def test_without_a_name_a_region_without_exactly_one_cluster_is_refused(self) -> None:
        self.config.eks_cluster = None
        self.stubber.add_response("list_clusters", {"clusters": ["a"], "nextToken": "page-2"}, {})
        self.stubber.add_response("list_clusters", {"clusters": ["b"]}, {"nextToken": "page-2"})
        with self.assertRaisesRegex(ValueError, r"'us-east-1' has 2 EKS clusters, not 1: \['a', 'b'\]"):
            self._describe()

        self.stubber.add_response("list_clusters", {"clusters": []}, {})
        with self.assertRaisesRegex(ValueError, "has 0 EKS clusters"):
            self._describe()


class TestCredentials(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.script = os.path.join(self.directory.name, "credentials.py")
        self.counter = os.path.join(self.directory.name, "runs")
        with open(self.script, "w") as script:
            script.write(CREDENTIALS_SCRIPT)

    @override
    def tearDown(self) -> None:
        self.directory.cleanup()

    def _command(self, expiration: str = "none", output: str = "ok") -> str:
        return f"{sys.executable} {self.script} {self.counter} {expiration} {output}"

    def _runs(self) -> int:
        if not os.path.exists(self.counter):
            return 0
        with open(self.counter) as counter:
            return len(counter.readlines())

    def _config(self, command: Optional[str]) -> EKSWorkerManagerConfig:
        config = make_config()
        config.aws_credentials_command = command
        return config

    def test_the_command_output_gives_the_credentials_and_their_expiry(self) -> None:
        access_key_id, secret_access_key, session_token, expires_at = _run_credentials_command(
            self._command("2030-01-02T03:04:05Z")
        )
        self.assertEqual((access_key_id, secret_access_key, session_token), ("AKIATEST", "secret", "token"))
        self.assertEqual(expires_at, datetime.datetime(2030, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc))

        *_, expires_at = _run_credentials_command(self._command("2030-01-02T03:04:05"))
        self.assertEqual(expires_at, datetime.datetime(2030, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc))

    def test_a_failed_command_raises_with_its_error_output(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "exited with 3: vault: permission denied"):
            _run_credentials_command(self._command(output="fail"))
        with self.assertRaisesRegex(RuntimeError, "must print JSON"):
            _run_credentials_command(self._command(output="garbage"))

    def test_credentials_that_expire_soon_are_fetched_again(self) -> None:
        soon = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(
            seconds=WORKER_MANAGER_EKS_CREDENTIALS_REFRESH_MARGIN_SECONDS / 2
        )
        credentials = AWSCredentials(self._config(self._command(soon.isoformat())))
        credentials.get_session()
        credentials.get_session()
        self.assertEqual(self._runs(), 2)

    def test_lasting_credentials_are_fetched_again_only_when_refused(self) -> None:
        credentials = AWSCredentials(self._config(self._command()))
        session = credentials.get_session()
        self.assertIs(credentials.get_session(), session)
        self.assertEqual(self._runs(), 1)

        credentials.renew()
        self.assertIsNot(credentials.get_session(), session)
        self.assertEqual(self._runs(), 2)

    def test_credentials_without_a_command_are_kept(self) -> None:
        """boto3 renews the credentials it finds itself, and a key in the config cannot change."""
        credentials = AWSCredentials(self._config(None))
        session = credentials.get_session()
        credentials.renew()
        self.assertIs(credentials.get_session(), session)
