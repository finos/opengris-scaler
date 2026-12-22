import contextlib
import dataclasses
import importlib.util
import io
import os
import shlex
import unittest
from typing import Optional
from unittest.mock import MagicMock, mock_open, patch

from scaler.config import defaults
from scaler.config.common.cloud_children import CloudChildrenConfig
from scaler.config.common.logging import LoggingConfig
from scaler.config.common.python_worker_environment import PythonWorkerEnvironmentConfig
from scaler.config.common.worker import WorkerConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.config_class import ConfigClass
from scaler.config.section.aws_batch_worker_manager import AWSBatchWorkerManagerConfig
from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig
from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig
from scaler.config.types.address import AddressConfig
from scaler.config.types.capability import CapabilitiesConfig
from scaler.utility.identifiers import WorkerManagerID
from scaler.worker_manager.cloud.aws_ecs.worker_manager import ECSWorkerProvisioner
from scaler.worker_manager.cloud.oci.worker_manager import OCIInstanceWorkerProvisioner
from scaler.worker_manager.cloud.orb_aws_ec2.worker_manager import ORBAWSEC2WorkerManager


@dataclasses.dataclass
class _LeafConfig(ConfigClass):
    value: int = 0
    name: str = "default"


@dataclasses.dataclass
class _RootConfig(ConfigClass):
    foo: Optional[_LeafConfig] = dataclasses.field(default=None, metadata=dict(subcommand="foo_section"))
    bar: Optional[_LeafConfig] = dataclasses.field(default=None, metadata=dict(subcommand="bar_section"))


@dataclasses.dataclass
class _RootWithCommonConfig(ConfigClass):
    log_level: str = "INFO"
    foo: Optional[_LeafConfig] = dataclasses.field(default=None, metadata=dict(subcommand="foo_section"))
    bar: Optional[_LeafConfig] = dataclasses.field(default=None, metadata=dict(subcommand="bar_section"))


# Two-level nested subcommands for nesting tests
@dataclasses.dataclass
class _Level2Config(ConfigClass):
    depth: int = 2


@dataclasses.dataclass
class _Level1Config(ConfigClass):
    inner: Optional[_Level2Config] = dataclasses.field(default=None, metadata=dict(subcommand="level2_section"))


@dataclasses.dataclass
class _NestedRootConfig(ConfigClass):
    level1: Optional[_Level1Config] = dataclasses.field(default=None, metadata=dict(subcommand="level1_section"))


class TestWorkerManagerSubcommands(unittest.TestCase):
    """Tests the subcommand= metadata path in ConfigClass."""

    @patch("sys.argv", ["prog", "foo", "--value", "42"])
    def test_foo_subcommand_selected(self) -> None:
        config = _RootConfig.parse("prog", "")
        self.assertIsNotNone(config.foo)
        self.assertIsNone(config.bar)
        self.assertEqual(config.foo.value, 42)

    @patch("sys.argv", ["prog", "bar", "--value", "7"])
    def test_bar_subcommand_selected(self) -> None:
        config = _RootConfig.parse("prog", "")
        self.assertIsNone(config.foo)
        self.assertIsNotNone(config.bar)
        self.assertEqual(config.bar.value, 7)

    @patch("sys.argv", ["prog", "foo"])
    def test_default_values_used(self) -> None:
        config = _RootConfig.parse("prog", "")
        self.assertIsNotNone(config.foo)
        self.assertEqual(config.foo.value, 0)
        self.assertEqual(config.foo.name, "default")

    @patch("sys.argv", ["prog", "foo", "--log-level", "DEBUG"])
    def test_root_level_fields_populated(self) -> None:
        config = _RootWithCommonConfig.parse("prog", "")
        self.assertEqual(config.log_level, "DEBUG")
        self.assertIsNotNone(config.foo)

    @patch("sys.argv", ["prog", "foo", "--value", "5"])
    @patch(
        "builtins.open",
        mock_open(
            read_data=b"""
            [foo_section]
            value = 99
            name = "from_toml"
            """
        ),
    )
    def test_cli_overrides_toml(self) -> None:
        with patch("sys.argv", ["prog", "--config", "cfg.toml", "foo", "--value", "5"]):
            config = _RootConfig.parse("prog", "")
        self.assertIsNotNone(config.foo)
        # CLI --value 5 should override TOML value 99
        self.assertEqual(config.foo.value, 5)
        # name not provided on CLI -> TOML value used
        self.assertEqual(config.foo.name, "from_toml")

    @patch(
        "builtins.open",
        mock_open(
            read_data=b"""
            [foo_section]
            value = 77
            """
        ),
    )
    def test_config_after_subcommand(self) -> None:
        """--config appearing after the sub-command name must still be loaded."""
        with patch("sys.argv", ["prog", "foo", "--config", "cfg.toml"]):
            config = _RootConfig.parse("prog", "")
        self.assertIsNotNone(config.foo)
        self.assertEqual(config.foo.value, 77)

    @patch(
        "builtins.open",
        mock_open(
            read_data=b"""
            [foo_section]
            value = 55
            """
        ),
    )
    def test_config_before_subcommand(self) -> None:
        """--config appearing before the sub-command name must still be loaded."""
        with patch("sys.argv", ["prog", "--config", "cfg.toml", "foo"]):
            config = _RootConfig.parse("prog", "")
        self.assertIsNotNone(config.foo)
        self.assertEqual(config.foo.value, 55)

    @patch("sys.argv", ["prog"])
    def test_no_subcommand_exits(self) -> None:
        with self.assertRaises(SystemExit):
            _RootConfig.parse("prog", "")

    @patch("sys.argv", ["prog", "bad_cmd"])
    def test_unknown_subcommand_exits(self) -> None:
        with self.assertRaises(SystemExit):
            _RootConfig.parse("prog", "")

    @patch("sys.argv", ["prog", "--help"])
    def test_help_exits(self) -> None:
        with self.assertRaises(SystemExit):
            _RootConfig.parse("prog", "")

    @patch("sys.argv", ["prog", "level1", "inner", "--depth", "99"])
    def test_nested_subcommands_route_correctly(self) -> None:
        config = _NestedRootConfig.parse("prog", "")
        self.assertIsNotNone(config.level1)
        self.assertIsNotNone(config.level1.inner)
        self.assertEqual(config.level1.inner.depth, 99)

    @patch("sys.argv", ["prog", "level1", "inner"])
    def test_nested_subcommands_unselected_are_none(self) -> None:
        config = _NestedRootConfig.parse("prog", "")
        self.assertIsNotNone(config.level1)
        self.assertIsNotNone(config.level1.inner)
        self.assertEqual(config.level1.inner.depth, 2)  # default


# ---------------------------------------------------------------------------
# Tests for the scaler_worker_manager subcommand interface
# ---------------------------------------------------------------------------

_NATIVE_BASE_ARGS = ["scaler_worker_manager", "native", "--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378"]


class TestWorkerManagerConfigFields(unittest.TestCase):
    """Tests that the subcommand interface correctly parses per-manager fields from CLI and TOML."""

    @patch("sys.argv", [*_NATIVE_BASE_ARGS, "--logging-level", "DEBUG"])
    def test_logging_level_from_cli(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378", "--logging-level", "DEBUG"],
        )
        self.assertEqual(config.logging_config.level, "DEBUG")

    @patch("sys.argv", [*_NATIVE_BASE_ARGS, "--logging-paths", "/tmp/scaler.log"])
    def test_logging_paths_from_cli(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378", "--logging-paths", "/tmp/scaler.log"],
        )
        self.assertIn("/tmp/scaler.log", config.logging_config.paths)

    def test_logging_defaults(self) -> None:
        from scaler.config.common.logging import LoggingConfig
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378"]
        )
        self.assertEqual(config.logging_config.level, LoggingConfig().level)

    def test_logging_level_from_toml(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        section_data = {
            "type": "native",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "worker_manager_id": "wm-test",
            "logging_level": "DEBUG",
        }
        config = NativeWorkerManagerConfig.parse_with_section("scaler_worker_manager", section_data, argv=[])
        self.assertEqual(config.logging_config.level, "DEBUG")

    def test_cli_overrides_toml_logging(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        section_data = {
            "type": "native",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "worker_manager_id": "wm-test",
            "logging_level": "DEBUG",
        }
        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", section_data, argv=["--logging-level", "WARNING"]
        )
        self.assertEqual(config.logging_config.level, "WARNING")

    def test_worker_io_threads_from_cli(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378", "--io-threads", "4"],
        )
        self.assertEqual(config.worker_config.io_threads, 4)

    def test_event_loop_from_cli(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378", "--event-loop", "builtin"],
        )
        self.assertEqual(config.worker_config.event_loop, "builtin")

    def test_per_manager_config_defaults(self) -> None:
        from scaler.config.common.worker import WorkerConfig
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378"]
        )
        self.assertEqual(config.worker_config.io_threads, WorkerConfig().io_threads)
        self.assertEqual(config.worker_config.event_loop, WorkerConfig().event_loop)

    def test_native_rejects_advertised_children_address(self) -> None:
        """Only cloud worker managers write a start command, so a native one refuses the flag instead of ignoring it."""
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        argv = [
            "--worker-manager-id",
            "wm-test",
            "tcp://127.0.0.1:6378",
            "--advertised-children-address",
            "tcp://1.2.3.4:1",
        ]
        with self.assertRaises(SystemExit):
            NativeWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_native_parent_link_parsed(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        argv = ["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378", "--parent-address", "tcp://1.2.3.4:1"]
        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=[*argv, "--unit-id", "unit-1"]
        )
        self.assertEqual(str(config.parent_address), "tcp://1.2.3.4:1")
        self.assertEqual(config.unit_id, "unit-1")

    def test_native_parent_address_without_unit_id_raises(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        argv = ["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378", "--parent-address", "tcp://1.2.3.4:1"]
        with self.assertRaisesRegex(ValueError, "parent_address and unit_id"):
            NativeWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)


_ORB_AWS_EC2_IMAGE_ARGV = [
    "tcp://127.0.0.1:6378",
    "--worker-manager-id",
    "wm-test",
    "--children-address",
    "tcp://203.0.113.10:6390",
    "--aws-region",
    "us-east-1",
    "--image-id",
    "ami-0528819f94f4f5fa5",
]
_ORB_AWS_EC2_AUTO_ARGV = [
    "tcp://127.0.0.1:6378",
    "--worker-manager-id",
    "wm-test",
    "--children-address",
    "tcp://203.0.113.10:6390",
    "--aws-region",
    "us-east-1",
    "--python-version",
    "3.13",
    "--requirements-txt",
    "opengris-scaler>=1.26.6",
]


_OCI_JOB_BASE_ARGV = [
    "tcp://127.0.0.1:6378",
    "--worker-manager-id",
    "wm-test",
    "--compartment-id",
    "ocid1.compartment.oc1..example",
    "--availability-domain",
    "AD-1",
    "--subnet-id",
    "ocid1.subnet.oc1.phx.example",
    "--container-image",
    "phx.ocir.io/namespace/scaler:latest",
    "--object-storage-namespace",
    "namespace",
    "--object-storage-bucket",
    "bucket",
]


class TestOCIJobWorkerManagerConfig(unittest.TestCase):
    """Tests that OCIJobWorkerManagerConfig correctly parses fields from CLI and TOML."""

    def test_required_fields_parsed(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        config = OCIJobWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=_OCI_JOB_BASE_ARGV)
        self.assertIsInstance(config, OCIJobWorkerManagerConfig)
        self.assertEqual(config.container_instance_config.compartment_id, "ocid1.compartment.oc1..example")
        self.assertEqual(config.container_instance_config.availability_domain, "AD-1")
        self.assertEqual(config.container_instance_config.subnet_id, "ocid1.subnet.oc1.phx.example")
        self.assertEqual(config.container_instance_config.container_image, "phx.ocir.io/namespace/scaler:latest")
        self.assertEqual(config.object_storage_namespace, "namespace")
        self.assertEqual(config.object_storage_bucket, "bucket")

    def test_defaults(self) -> None:
        from scaler.config.common.oci_container_instance import DEFAULT_OCI_INSTANCE_SHAPE, DEFAULT_OCI_REGION
        from scaler.config.section.oci_job_worker_manager import (
            DEFAULT_OCI_JOB_TIMEOUT_SECONDS,
            DEFAULT_OCI_MAX_CONCURRENT_JOBS,
            DEFAULT_OCI_OBJECT_STORAGE_PREFIX,
            OCIJobWorkerManagerConfig,
        )
        from scaler.config.types.oci_auth_type import OCIAuthType

        config = OCIJobWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=_OCI_JOB_BASE_ARGV)
        self.assertEqual(config.object_storage_prefix, DEFAULT_OCI_OBJECT_STORAGE_PREFIX)
        self.assertEqual(config.instance_ocpus, 1.0)
        self.assertEqual(config.instance_memory_gb, 6.0)
        self.assertEqual(config.max_concurrent_jobs, DEFAULT_OCI_MAX_CONCURRENT_JOBS)
        self.assertEqual(config.job_timeout_seconds, DEFAULT_OCI_JOB_TIMEOUT_SECONDS)
        self.assertEqual(config.container_instance_config.instance_shape, DEFAULT_OCI_INSTANCE_SHAPE)
        self.assertEqual(config.container_instance_config.oci_region, DEFAULT_OCI_REGION)
        self.assertEqual(config.container_instance_config.auth_type, OCIAuthType.config_file)

    def test_optional_cli_fields(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        config = OCIJobWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=[
                *_OCI_JOB_BASE_ARGV,
                "--max-concurrent-jobs",
                "10",
                "--job-timeout-seconds",
                "1200",
                "--instance-ocpus",
                "2.0",
                "--instance-memory-gb",
                "12.0",
                "--oci-region",
                "eu-frankfurt-1",
            ],
        )
        self.assertEqual(config.max_concurrent_jobs, 10)
        self.assertEqual(config.job_timeout_seconds, 1200)
        self.assertEqual(config.instance_ocpus, 2.0)
        self.assertEqual(config.instance_memory_gb, 12.0)
        self.assertEqual(config.container_instance_config.oci_region, "eu-frankfurt-1")

    def test_logging_level_from_cli(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        config = OCIJobWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=[*_OCI_JOB_BASE_ARGV, "--logging-level", "DEBUG"]
        )
        self.assertEqual(config.logging_config.level, "DEBUG")

    def test_missing_compartment_id_raises(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--availability-domain",
            "AD-1",
            "--subnet-id",
            "ocid1.subnet.oc1.phx.example",
            "--container-image",
            "phx.ocir.io/namespace/scaler:latest",
            "--object-storage-namespace",
            "namespace",
            "--object-storage-bucket",
            "bucket",
        ]
        with self.assertRaises(SystemExit):
            OCIJobWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_object_storage_namespace_raises(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--compartment-id",
            "ocid1.compartment.oc1..example",
            "--availability-domain",
            "AD-1",
            "--subnet-id",
            "ocid1.subnet.oc1.phx.example",
            "--container-image",
            "phx.ocir.io/namespace/scaler:latest",
            "--object-storage-bucket",
            "bucket",
        ]
        with self.assertRaises(SystemExit):
            OCIJobWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_object_storage_bucket_raises(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--compartment-id",
            "ocid1.compartment.oc1..example",
            "--availability-domain",
            "AD-1",
            "--subnet-id",
            "ocid1.subnet.oc1.phx.example",
            "--container-image",
            "phx.ocir.io/namespace/scaler:latest",
            "--object-storage-namespace",
            "namespace",
        ]
        with self.assertRaises(SystemExit):
            OCIJobWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_invalid_instance_ocpus_raises(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        with self.assertRaises(ValueError):
            OCIJobWorkerManagerConfig.parse_with_section(
                "scaler_worker_manager", {}, argv=[*_OCI_JOB_BASE_ARGV, "--instance-ocpus", "0"]
            )

    def test_invalid_max_concurrent_jobs_raises(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        with self.assertRaises(ValueError):
            OCIJobWorkerManagerConfig.parse_with_section(
                "scaler_worker_manager", {}, argv=[*_OCI_JOB_BASE_ARGV, "--max-concurrent-jobs", "0"]
            )

    def test_from_toml(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        section_data = {
            "type": "oci_job",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "worker_manager_id": "wm-test",
            "compartment_id": "ocid1.compartment.oc1..example",
            "availability_domain": "AD-1",
            "subnet_id": "ocid1.subnet.oc1.phx.example",
            "container_image": "phx.ocir.io/namespace/scaler:latest",
            "object_storage_namespace": "namespace",
            "object_storage_bucket": "bucket",
            "max_concurrent_jobs": 20,
            "job_timeout_seconds": 900,
        }
        config = OCIJobWorkerManagerConfig.parse_with_section("scaler_worker_manager", section_data, argv=[])
        self.assertEqual(config.max_concurrent_jobs, 20)
        self.assertEqual(config.job_timeout_seconds, 900)

    def test_cli_overrides_toml(self) -> None:
        from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig

        section_data = {
            "type": "oci_job",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "worker_manager_id": "wm-test",
            "compartment_id": "ocid1.compartment.oc1..example",
            "availability_domain": "AD-1",
            "subnet_id": "ocid1.subnet.oc1.phx.example",
            "container_image": "phx.ocir.io/namespace/scaler:latest",
            "object_storage_namespace": "namespace",
            "object_storage_bucket": "bucket",
            "max_concurrent_jobs": 20,
        }
        config = OCIJobWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", section_data, argv=["--max-concurrent-jobs", "5"]
        )
        self.assertEqual(config.max_concurrent_jobs, 5)


_OCI_INSTANCE_BASE_ARGV = [
    "tcp://127.0.0.1:6378",
    "--worker-manager-id",
    "wm-test",
    "--children-address",
    "tcp://203.0.113.10:6390",
    "--compartment-id",
    "ocid1.compartment.oc1..example",
    "--availability-domain",
    "AD-1",
    "--subnet-id",
    "ocid1.subnet.oc1.phx.example",
    "--container-image",
    "phx.ocir.io/namespace/scaler:latest",
    "--python-version",
    "3.12",
    "--requirements-txt",
    "opengris-scaler>=1.26.6",
]


class TestOCIInstanceWorkerManagerConfig(unittest.TestCase):
    """Tests that OCIInstanceWorkerManagerConfig correctly parses fields from CLI and TOML."""

    def test_required_fields_parsed(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        config = OCIInstanceWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=_OCI_INSTANCE_BASE_ARGV
        )
        self.assertIsInstance(config, OCIInstanceWorkerManagerConfig)
        self.assertEqual(config.container_instance_config.compartment_id, "ocid1.compartment.oc1..example")
        self.assertEqual(config.container_instance_config.availability_domain, "AD-1")
        self.assertEqual(config.container_instance_config.subnet_id, "ocid1.subnet.oc1.phx.example")
        self.assertEqual(config.container_instance_config.container_image, "phx.ocir.io/namespace/scaler:latest")
        self.assertEqual(config.python_worker_environment.python_version, "3.12")
        self.assertEqual(config.python_worker_environment.requirements_txt, "opengris-scaler>=1.26.6")

    def test_defaults(self) -> None:
        from scaler.config.common.oci_container_instance import DEFAULT_OCI_INSTANCE_SHAPE, DEFAULT_OCI_REGION
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig
        from scaler.config.types.oci_auth_type import OCIAuthType

        config = OCIInstanceWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=_OCI_INSTANCE_BASE_ARGV
        )
        self.assertEqual(config.instance_ocpus, 4.0)
        self.assertEqual(config.instance_memory_gb, 30.0)
        self.assertEqual(config.container_instance_config.instance_shape, DEFAULT_OCI_INSTANCE_SHAPE)
        self.assertEqual(config.container_instance_config.oci_region, DEFAULT_OCI_REGION)
        self.assertEqual(config.container_instance_config.auth_type, OCIAuthType.config_file)

    def test_optional_cli_fields(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        config = OCIInstanceWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=[
                *_OCI_INSTANCE_BASE_ARGV,
                "--instance-ocpus",
                "8.0",
                "--instance-memory-gb",
                "64.0",
                "--oci-region",
                "eu-frankfurt-1",
            ],
        )
        self.assertEqual(config.instance_ocpus, 8.0)
        self.assertEqual(config.instance_memory_gb, 64.0)
        self.assertEqual(config.container_instance_config.oci_region, "eu-frankfurt-1")

    def test_logging_level_from_cli(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        config = OCIInstanceWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=[*_OCI_INSTANCE_BASE_ARGV, "--logging-level", "DEBUG"]
        )
        self.assertEqual(config.logging_config.level, "DEBUG")

    def test_missing_compartment_id_raises(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--availability-domain",
            "AD-1",
            "--subnet-id",
            "ocid1.subnet.oc1.phx.example",
            "--container-image",
            "phx.ocir.io/namespace/scaler:latest",
            "--python-version",
            "3.12",
            "--requirements-txt",
            "opengris-scaler>=1.26.6",
        ]
        with self.assertRaises(SystemExit):
            OCIInstanceWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_availability_domain_raises(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--compartment-id",
            "ocid1.compartment.oc1..example",
            "--subnet-id",
            "ocid1.subnet.oc1.phx.example",
            "--container-image",
            "phx.ocir.io/namespace/scaler:latest",
            "--python-version",
            "3.12",
            "--requirements-txt",
            "opengris-scaler>=1.26.6",
        ]
        with self.assertRaises(SystemExit):
            OCIInstanceWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_subnet_id_raises(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--compartment-id",
            "ocid1.compartment.oc1..example",
            "--availability-domain",
            "AD-1",
            "--container-image",
            "phx.ocir.io/namespace/scaler:latest",
            "--python-version",
            "3.12",
            "--requirements-txt",
            "opengris-scaler>=1.26.6",
        ]
        with self.assertRaises(SystemExit):
            OCIInstanceWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_container_image_raises(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--compartment-id",
            "ocid1.compartment.oc1..example",
            "--availability-domain",
            "AD-1",
            "--subnet-id",
            "ocid1.subnet.oc1.phx.example",
            "--python-version",
            "3.12",
            "--requirements-txt",
            "opengris-scaler>=1.26.6",
        ]
        with self.assertRaises(SystemExit):
            OCIInstanceWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_python_version_raises(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--compartment-id",
            "ocid1.compartment.oc1..example",
            "--availability-domain",
            "AD-1",
            "--subnet-id",
            "ocid1.subnet.oc1.phx.example",
            "--container-image",
            "phx.ocir.io/namespace/scaler:latest",
            "--requirements-txt",
            "opengris-scaler>=1.26.6",
        ]
        with self.assertRaises(ValueError):
            OCIInstanceWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_children_address_raises(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        argv = [arg for arg in _OCI_INSTANCE_BASE_ARGV if arg not in ("--children-address", "tcp://203.0.113.10:6390")]
        with self.assertRaisesRegex(ValueError, "children_address"):
            OCIInstanceWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_requirements_txt_raises(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        argv = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--compartment-id",
            "ocid1.compartment.oc1..example",
            "--availability-domain",
            "AD-1",
            "--subnet-id",
            "ocid1.subnet.oc1.phx.example",
            "--container-image",
            "phx.ocir.io/namespace/scaler:latest",
            "--python-version",
            "3.12",
        ]
        with self.assertRaises(ValueError):
            OCIInstanceWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_invalid_instance_ocpus_raises(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        with self.assertRaises(ValueError):
            OCIInstanceWorkerManagerConfig.parse_with_section(
                "scaler_worker_manager", {}, argv=[*_OCI_INSTANCE_BASE_ARGV, "--instance-ocpus", "0"]
            )

    def test_from_toml(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        section_data = {
            "type": "oci_instance",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "worker_manager_id": "wm-test",
            "children_address": "tcp://203.0.113.10:6390",
            "compartment_id": "ocid1.compartment.oc1..example",
            "availability_domain": "AD-1",
            "subnet_id": "ocid1.subnet.oc1.phx.example",
            "container_image": "phx.ocir.io/namespace/scaler:latest",
            "python_version": "3.12",
            "requirements_txt": "opengris-scaler>=1.26.6",
            "instance_ocpus": 8.0,
            "instance_memory_gb": 64.0,
        }
        config = OCIInstanceWorkerManagerConfig.parse_with_section("scaler_worker_manager", section_data, argv=[])
        self.assertEqual(config.instance_ocpus, 8.0)
        self.assertEqual(config.instance_memory_gb, 64.0)

    def test_cli_overrides_toml(self) -> None:
        from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig

        section_data = {
            "type": "oci_instance",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "worker_manager_id": "wm-test",
            "children_address": "tcp://203.0.113.10:6390",
            "compartment_id": "ocid1.compartment.oc1..example",
            "availability_domain": "AD-1",
            "subnet_id": "ocid1.subnet.oc1.phx.example",
            "container_image": "phx.ocir.io/namespace/scaler:latest",
            "python_version": "3.12",
            "requirements_txt": "opengris-scaler>=1.26.6",
            "instance_ocpus": 8.0,
        }
        config = OCIInstanceWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", section_data, argv=["--instance-ocpus", "2.0"]
        )
        self.assertEqual(config.instance_ocpus, 2.0)

    @unittest.skipUnless(importlib.util.find_spec("oci") is not None, "oci SDK not installed")
    def test_oci_instance_subcommand_dispatches_worker_manager(self) -> None:
        with (
            patch("sys.argv", ["scaler_worker_manager", "oci_instance", *_OCI_INSTANCE_BASE_ARGV]),
            patch("scaler.entry_points.worker_manager.bootstrap_process"),
            patch("scaler.entry_points.worker_manager.register_event_loop"),
            patch("scaler.worker_manager.cloud.oci.worker_manager.OCIInstanceWorkerManager") as mock_mgr,
        ):
            mock_mgr.return_value.run.return_value = None
            from scaler.entry_points.worker_manager import main

            main()

        mock_mgr.assert_called_once()
        mock_mgr.return_value.run.assert_called_once()


_ECS_BASE_ARGV = [
    "tcp://127.0.0.1:6378",
    "--worker-manager-id",
    "wm-test",
    "--children-address",
    "tcp://203.0.113.10:6390",
    "--ecs-subnets",
    "subnet-0abc123",
    "--python-version",
    "3.12",
    "--requirements-txt",
    "tomli\nopengris-scaler[otel]\n",
]


class TestECSWorkerManagerConfig(unittest.TestCase):
    """Tests that ECSWorkerManagerConfig takes its requirements the way the other cloud worker managers do."""

    def test_python_worker_environment_parsed(self) -> None:
        from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig

        config = ECSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=_ECS_BASE_ARGV)
        self.assertEqual(config.python_worker_environment.python_version, "3.12")
        self.assertEqual(config.python_worker_environment.requirements_txt, "tomli\nopengris-scaler[otel]\n")

    def test_missing_requirements_txt_raises(self) -> None:
        from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig

        argv = _ECS_BASE_ARGV[: _ECS_BASE_ARGV.index("--requirements-txt")]
        with self.assertRaisesRegex(ValueError, "--requirements-txt"):
            ECSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_missing_python_version_raises(self) -> None:
        from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig

        argv = [arg for arg in _ECS_BASE_ARGV if arg not in ("--python-version", "3.12")]
        with self.assertRaisesRegex(ValueError, "--python-version"):
            ECSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_otel_check_accepts_otel_extra_after_other_requirements(self) -> None:
        from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig
        from scaler.worker_manager.cloud.aws_ecs.worker_manager import ECSWorkerProvisioner

        config = ECSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=_ECS_BASE_ARGV)
        children_address = config.worker_manager_config.children_address
        assert children_address is not None
        with (
            patch.dict(os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318"}),
            patch("scaler.worker_manager.cloud.aws_ecs.worker_manager.boto3"),
        ):
            ECSWorkerProvisioner(config, children_address)

    def test_otel_check_rejects_requirements_without_otel_extra(self) -> None:
        from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig
        from scaler.worker_manager.cloud.aws_ecs.worker_manager import ECSWorkerProvisioner

        argv = [*_ECS_BASE_ARGV[:-1], "tomli\nopengris-scaler\n"]
        config = ECSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)
        children_address = config.worker_manager_config.children_address
        assert children_address is not None
        with (
            patch.dict(os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318"}),
            patch("scaler.worker_manager.cloud.aws_ecs.worker_manager.boto3"),
            self.assertRaisesRegex(ValueError, "opengris-scaler\\[otel\\]"),
        ):
            ECSWorkerProvisioner(config, children_address)


_AWS_BATCH_BASE_ARGV = [
    "tcp://127.0.0.1:6378",
    "--worker-manager-id",
    "wm-test",
    "--job-queue",
    "queue",
    "--job-definition",
    "definition",
    "--s3-bucket",
    "bucket",
]


class TestAWSBatchWorkerManagerConfig(unittest.TestCase):
    def test_a_job_timeout_aws_batch_would_reject_raises(self) -> None:
        """AWS Batch takes 60 seconds or more: a shorter timeout would fail every job, not the start."""

        def parse(job_timeout_seconds: str) -> AWSBatchWorkerManagerConfig:
            argv = [*_AWS_BATCH_BASE_ARGV, "--job-timeout-seconds", job_timeout_seconds]
            return AWSBatchWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

        self.assertEqual(parse("60").job_timeout_seconds, 60)
        with self.assertRaisesRegex(ValueError, "at least 60"):
            parse("59")


class TestORBAWSEC2WorkerManagerSubcommand(unittest.TestCase):
    """Tests that ORBAWSEC2WorkerManagerConfig is correctly parsed via parse_with_section."""

    def test_orb_aws_ec2_image_id_parsed(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=_ORB_AWS_EC2_IMAGE_ARGV
        )
        self.assertIsInstance(config, ORBAWSEC2WorkerManagerConfig)
        self.assertEqual(config.image_id, "ami-0528819f94f4f5fa5")
        self.assertIsNone(config.python_worker_environment.python_version)
        self.assertIsNone(config.python_worker_environment.requirements_txt)

    def test_orb_aws_ec2_auto_install_mode_parsed(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=_ORB_AWS_EC2_AUTO_ARGV
        )
        self.assertIsNone(config.image_id)
        self.assertEqual(config.python_worker_environment.python_version, "3.13")
        self.assertEqual(config.python_worker_environment.requirements_txt, "opengris-scaler>=1.26.6")

    def test_orb_aws_ec2_advertised_children_address_parsed(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=[*_ORB_AWS_EC2_IMAGE_ARGV, "--advertised-children-address", "tcp://1.2.3.4:1"],
        )
        self.assertEqual(str(config.cloud_children_config.advertised_children_address), "tcp://1.2.3.4:1")

    def test_orb_aws_ec2_unit_startup_timeout_parsed(self) -> None:
        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=[*_ORB_AWS_EC2_IMAGE_ARGV, "--unit-startup-timeout-seconds", "1800"]
        )
        self.assertEqual(config.cloud_children_config.unit_startup_timeout_seconds, 1800)

    def test_unit_startup_timeout_must_be_positive(self) -> None:
        with self.assertRaises(ValueError):
            CloudChildrenConfig(unit_startup_timeout_seconds=0)

    def test_orb_aws_ec2_rejects_parent_address(self) -> None:
        """Only a native worker manager runs as a child, so a cloud one refuses the flag instead of ignoring it."""
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        with self.assertRaises(SystemExit):
            ORBAWSEC2WorkerManagerConfig.parse_with_section(
                "scaler_worker_manager", {}, argv=[*_ORB_AWS_EC2_IMAGE_ARGV, "--parent-address", "tcp://1.2.3.4:1"]
            )

    def test_orb_aws_ec2_defaults(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=_ORB_AWS_EC2_IMAGE_ARGV
        )
        self.assertEqual(config.instance_type, "t2.micro")
        self.assertEqual(config.network_backend, defaults.SCALER_NETWORK_BACKEND)

    def test_orb_aws_ec2_missing_aws_region_raises(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        argv_without_region = [
            "tcp://127.0.0.1:6378",
            "--worker-manager-id",
            "wm-test",
            "--image-id",
            "ami-0528819f94f4f5fa5",
        ]
        with self.assertRaises(SystemExit):
            ORBAWSEC2WorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv_without_region)

    def test_orb_aws_ec2_missing_children_address_raises(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        argv = [arg for arg in _ORB_AWS_EC2_IMAGE_ARGV if arg not in ("--children-address", "tcp://203.0.113.10:6390")]
        with self.assertRaisesRegex(ValueError, "children_address"):
            ORBAWSEC2WorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)

    def test_orb_aws_ec2_instance_type_and_region_from_cli(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=[*_ORB_AWS_EC2_IMAGE_ARGV, "--instance-type", "t3.medium", "--aws-region", "eu-west-1"],
        )
        self.assertEqual(config.instance_type, "t3.medium")
        self.assertEqual(config.aws_region, "eu-west-1")

    def test_orb_aws_ec2_logging_level_from_cli(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=[*_ORB_AWS_EC2_IMAGE_ARGV, "--logging-level", "DEBUG"]
        )
        self.assertEqual(config.logging_config.level, "DEBUG")

    def test_orb_aws_ec2_no_mode_raises(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        with self.assertRaises(ValueError):
            ORBAWSEC2WorkerManagerConfig.parse_with_section(
                "scaler_worker_manager",
                {},
                argv=["tcp://127.0.0.1:6378", "--worker-manager-id", "wm-test", "--aws-region", "us-east-1"],
            )

    def test_orb_aws_ec2_image_id_and_python_version_raises(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        with self.assertRaises(ValueError):
            ORBAWSEC2WorkerManagerConfig.parse_with_section(
                "scaler_worker_manager",
                {},
                argv=[
                    "tcp://127.0.0.1:6378",
                    "--worker-manager-id",
                    "wm-test",
                    "--aws-region",
                    "us-east-1",
                    "--image-id",
                    "ami-0528819f94f4f5fa5",
                    "--python-version",
                    "3.13",
                    "--requirements-txt",
                    "opengris-scaler",
                ],
            )

    def test_orb_aws_ec2_python_version_without_requirements_raises(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        with self.assertRaises(ValueError):
            ORBAWSEC2WorkerManagerConfig.parse_with_section(
                "scaler_worker_manager",
                {},
                argv=[
                    "tcp://127.0.0.1:6378",
                    "--worker-manager-id",
                    "wm-test",
                    "--aws-region",
                    "us-east-1",
                    "--python-version",
                    "3.13",
                ],
            )

    def test_orb_aws_ec2_instance_tags_default_empty(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=_ORB_AWS_EC2_IMAGE_ARGV
        )
        self.assertEqual(config.instance_tags, {})

    def test_orb_aws_ec2_instance_tags_single_tag_from_cli(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=[*_ORB_AWS_EC2_IMAGE_ARGV, "--instance-tags", "Name=my-worker"]
        )
        self.assertEqual(config.instance_tags, {"Name": "my-worker"})

    def test_orb_aws_ec2_instance_tags_multiple_tags_from_cli(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=[*_ORB_AWS_EC2_IMAGE_ARGV, "--instance-tags", "Name=my-worker,Env=prod,Team=data"],
        )
        self.assertEqual(config.instance_tags, {"Name": "my-worker", "Env": "prod", "Team": "data"})

    def test_orb_aws_ec2_instance_tags_value_with_equals_from_cli(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        config = ORBAWSEC2WorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=[*_ORB_AWS_EC2_IMAGE_ARGV, "--instance-tags", "Tag=key=val"]
        )
        self.assertEqual(config.instance_tags, {"Tag": "key=val"})

    def test_orb_aws_ec2_instance_tags_from_toml(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        section_data = {
            "type": "orb_aws_ec2",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "worker_manager_id": "wm-test",
            "children_address": "tcp://203.0.113.10:6390",
            "aws_region": "us-east-1",
            "image_id": "ami-0528819f94f4f5fa5",
            "instance_tags": "Name=my-worker,Env=prod",
        }
        config = ORBAWSEC2WorkerManagerConfig.parse_with_section("scaler_worker_manager", section_data, argv=[])
        self.assertEqual(config.instance_tags, {"Name": "my-worker", "Env": "prod"})

    def test_orb_aws_ec2_requirements_without_python_version_raises(self) -> None:
        from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig

        with self.assertRaises(ValueError):
            ORBAWSEC2WorkerManagerConfig.parse_with_section(
                "scaler_worker_manager",
                {},
                argv=[
                    "tcp://127.0.0.1:6378",
                    "--worker-manager-id",
                    "wm-test",
                    "--aws-region",
                    "us-east-1",
                    "--requirements-txt",
                    "opengris-scaler",
                ],
            )


ORB_CHILDREN_ADDRESS = "tcp://203.0.113.10:6390"


def _make_orb_config(
    *,
    image_id: Optional[str] = None,
    python_version: Optional[str] = None,
    requirements_txt: Optional[str] = None,
    aws_region: str = "us-east-1",
) -> ORBAWSEC2WorkerManagerConfig:
    wmc = WorkerManagerConfig(
        scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:6378"),
        worker_manager_id=WorkerManagerID.from_string("wm-test"),
        children_address=AddressConfig.from_string(ORB_CHILDREN_ADDRESS),
    )
    return ORBAWSEC2WorkerManagerConfig(
        worker_manager_config=wmc,
        image_id=image_id,
        python_worker_environment=PythonWorkerEnvironmentConfig(
            python_version=python_version, requirements_txt=requirements_txt
        ),
        aws_region=aws_region,
        worker_config=WorkerConfig(),
        logging_config=LoggingConfig(),
    )


class TestCloudChildCapabilities(unittest.IsolatedAsyncioTestCase):
    async def test_sorted_capabilities_reach_the_native_child(self) -> None:
        await self._check_commands("linux,-gpu", ["--per-worker-capabilities=-gpu,linux"])

    async def test_empty_capabilities_are_omitted(self) -> None:
        await self._check_commands("", [])

    async def _check_commands(self, value: str, expected_options: list[str]) -> None:
        address = AddressConfig.from_string(ORB_CHILDREN_ADDRESS)
        capabilities = CapabilitiesConfig.from_string(value)
        ecs = ECSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=_ECS_BASE_ARGV)
        ecs.worker_config.per_worker_capabilities = capabilities
        with patch("boto3.Session"):
            ecs_command = ECSWorkerProvisioner(ecs, address)._build_task_command("unit-1")

        oci = OCIInstanceWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=_OCI_INSTANCE_BASE_ARGV
        )
        oci.worker_config.per_worker_capabilities = capabilities
        with patch.object(OCIInstanceWorkerProvisioner, "_initialize_oci_client"):
            provisioner = OCIInstanceWorkerProvisioner(oci, max_instances=1, children_address=address)
        client = MagicMock()
        provisioner._container_instances_client = client
        await provisioner.create_unit("unit-1")
        details = client.create_container_instance.call_args.kwargs["create_container_instance_details"]
        oci_command = details.containers[0].environment_variables["COMMAND"]

        orb = _make_orb_config(image_id="ami-abc123")
        orb.worker_config.per_worker_capabilities = capabilities
        script = ORBAWSEC2WorkerManager(orb)._create_user_data("unit-1", 4, address)
        orb_command = script.split("nohup ", 1)[1].split(" > ", 1)[0].replace("\\\n", "")

        for provider, command in (("ECS", ecs_command), ("OCI", oci_command), ("ORB", orb_command)):
            with self.subTest(provider=provider):
                program, manager, *argv = shlex.split(command)
                self.assertEqual((program, manager), ("scaler_worker_manager", "native"))
                child = NativeWorkerManagerConfig.parse_with_section(program, {}, argv=argv)
                self.assertEqual(child.worker_config.per_worker_capabilities, capabilities)
                self.assertEqual([arg for arg in argv if arg.startswith("--per-worker-capabilities")], expected_options)


class TestORBAWSEC2CreateUserData(unittest.TestCase):
    """Tests for ORBAWSEC2WorkerManager._create_user_data covering the two environment modes."""

    def _make_worker_manager(self, **kwargs: str) -> ORBAWSEC2WorkerManager:
        return ORBAWSEC2WorkerManager(_make_orb_config(**kwargs))

    def test_image_id_mode_skips_install(self) -> None:
        worker_manager = self._make_worker_manager(image_id="ami-abc123")
        script = worker_manager._create_user_data(
            "unit-1", workers_per_instance=4, children_address=AddressConfig.from_string(ORB_CHILDREN_ADDRESS)
        )
        self.assertNotIn("dnf", script)
        self.assertNotIn("pip install", script)
        self.assertNotIn("venv", script)

    def test_auto_install_mode_installs_python(self) -> None:
        worker_manager = self._make_worker_manager(python_version="3.13", requirements_txt="opengris-scaler>=1.26.6")
        script = worker_manager._create_user_data(
            "unit-1", workers_per_instance=4, children_address=AddressConfig.from_string(ORB_CHILDREN_ADDRESS)
        )
        self.assertIn("--python 3.13", script)

    def test_auto_install_mode_embeds_literal_requirements(self) -> None:
        worker_manager = self._make_worker_manager(
            python_version="3.13", requirements_txt="opengris-scaler>=1.26.6\nboto3"
        )
        script = worker_manager._create_user_data(
            "unit-1", workers_per_instance=4, children_address=AddressConfig.from_string(ORB_CHILDREN_ADDRESS)
        )
        self.assertIn("opengris-scaler>=1.26.6", script)
        self.assertIn("boto3", script)
        self.assertIn("pip install -r /tmp/requirements.txt", script)

    def test_auto_install_mode_reads_requirements_file(self) -> None:
        import unittest.mock

        file_content = "opengris-scaler>=1.26.6\nboto3\nnumpy\n"
        with (
            unittest.mock.patch("os.path.isfile", return_value=True),
            unittest.mock.patch("builtins.open", unittest.mock.mock_open(read_data=file_content)),
        ):
            worker_manager = self._make_worker_manager(
                python_version="3.13", requirements_txt="/path/to/requirements.txt"
            )
            script = worker_manager._create_user_data(
                "unit-1", workers_per_instance=4, children_address=AddressConfig.from_string(ORB_CHILDREN_ADDRESS)
            )

        self.assertIn("opengris-scaler>=1.26.6", script)
        self.assertIn("numpy", script)
        self.assertIn("pip install -r /tmp/requirements.txt", script)

    def test_image_id_mode_launches_worker_manager(self) -> None:
        worker_manager = self._make_worker_manager(image_id="ami-abc123")
        script = worker_manager._create_user_data(
            "unit-1", workers_per_instance=4, children_address=AddressConfig.from_string(ORB_CHILDREN_ADDRESS)
        )
        self.assertIn("scaler_worker_manager native", script)

    def test_child_manager_dials_this_manager_as_its_unit(self) -> None:
        worker_manager = self._make_worker_manager(image_id="ami-abc123")
        script = worker_manager._create_user_data(
            "unit-1", workers_per_instance=4, children_address=AddressConfig.from_string(ORB_CHILDREN_ADDRESS)
        )
        self.assertIn("--parent-address tcp://203.0.113.10:6390", script)
        self.assertIn("--unit-id unit-1", script)
        self.assertIn("--max-task-concurrency 4", script)
        self.assertNotIn("--mode", script)

    def test_auto_install_mode_launches_worker_manager(self) -> None:
        worker_manager = self._make_worker_manager(python_version="3.13", requirements_txt="opengris-scaler>=1.26.6")
        script = worker_manager._create_user_data(
            "unit-1", workers_per_instance=4, children_address=AddressConfig.from_string(ORB_CHILDREN_ADDRESS)
        )
        self.assertIn("scaler_worker_manager native", script)


class TestWorkerManagerMain(unittest.TestCase):
    """Tests for the main() entry point dispatch and error handling."""

    def test_no_matching_type_exits(self) -> None:
        """When --config is provided but has no matching type, exit with error."""
        toml_content = b"""
[[worker_manager]]
type = "symphony"
scheduler_address = "tcp://127.0.0.1:6378"
worker_manager_id = "wm-sym"
service_name = "svc"
"""
        with patch("builtins.open", mock_open(read_data=toml_content)):
            with patch("sys.argv", ["scaler_worker_manager", "native", "--config", "cfg.toml"]):
                from scaler.entry_points.worker_manager import main

                with self.assertRaises(SystemExit) as ctx:
                    main()
                self.assertEqual(ctx.exception.code, 1)

    def test_multiple_matching_types_exits(self) -> None:
        """When config has two entries of the same type, exit with error."""
        toml_content = b"""
[[worker_manager]]
type = "native"
scheduler_address = "tcp://127.0.0.1:6378"
worker_manager_id = "wm-1"

[[worker_manager]]
type = "native"
scheduler_address = "tcp://127.0.0.1:6378"
worker_manager_id = "wm-2"
"""
        with patch("builtins.open", mock_open(read_data=toml_content)):
            with patch("sys.argv", ["scaler_worker_manager", "native", "--config", "cfg.toml"]):
                from scaler.entry_points.worker_manager import main

                with self.assertRaises(SystemExit) as ctx:
                    main()
                self.assertEqual(ctx.exception.code, 1)

    def test_unknown_type_exits(self) -> None:
        """Unknown subcommand exits with argparse's usage error."""
        with patch("sys.argv", ["scaler_worker_manager", "nonexistent"]), contextlib.redirect_stderr(io.StringIO()):
            from scaler.entry_points.worker_manager import main

            with self.assertRaises(SystemExit) as ctx:
                main()
            self.assertEqual(ctx.exception.code, 2)

    def test_type_is_the_first_argument(self) -> None:
        """A type name given as the value of an option before the type does not choose the type."""
        argv = ["scaler_worker_manager", "--worker-manager-id", "symphony", "native", "tcp://127.0.0.1:6378"]
        with (
            patch("sys.argv", argv),
            patch("scaler.entry_points.worker_manager.bootstrap_process") as mock_bootstrap,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            from scaler.entry_points.worker_manager import main

            with self.assertRaises(SystemExit) as ctx:
                main()

        self.assertEqual(ctx.exception.code, 2)
        mock_bootstrap.assert_not_called()

    def test_unknown_keys_are_named(self) -> None:
        toml_content = b"""
[[worker_manager]]
type = "native"
scheduler_address = "tcp://127.0.0.1:6378"
worker_manager_id = "wm"
max_task_concurency = 1

[[worker_manager]]
type = "symphony"
unknown_to_the_native_worker_manager = 1
"""
        with (
            patch("builtins.open", mock_open(read_data=toml_content)),
            patch("sys.argv", ["scaler_worker_manager", "native", "--config", "cfg.toml"]),
            patch("scaler.entry_points.worker_manager.bootstrap_process"),
            patch("scaler.entry_points.worker_manager.register_event_loop"),
            patch("scaler.worker_manager.native.worker_manager.NativeWorkerManager"),
            contextlib.redirect_stderr(io.StringIO()) as stderr,
        ):
            from scaler.entry_points.worker_manager import main

            main()

        self.assertEqual(
            stderr.getvalue(),
            "warning: ignoring unknown config key max_task_concurency in [worker_manager],"
            " did you mean max_task_concurrency?\n",
        )

    def test_children_address_is_not_read_as_a_config_file(self) -> None:
        """argparse reads a -ca that it does not know as -c with the value "a"."""
        children_address = "tcp://127.0.0.1:6390"
        with (
            patch("sys.argv", [*_NATIVE_BASE_ARGS, "-ca", children_address]),
            patch("scaler.entry_points.worker_manager.bootstrap_process"),
            patch("scaler.entry_points.worker_manager.register_event_loop"),
            patch("scaler.worker_manager.native.worker_manager.NativeWorkerManager") as mock_manager,
        ):
            from scaler.entry_points.worker_manager import main

            main()

        (config,) = mock_manager.call_args.args
        self.assertEqual(str(config.worker_manager_config.children_address), children_address)

    @unittest.skipUnless(importlib.util.find_spec("oci") is not None, "oci SDK not installed")
    def test_oci_job_subcommand_dispatches_worker_manager(self) -> None:
        with (
            patch("sys.argv", ["scaler_worker_manager", "oci_job", *_OCI_JOB_BASE_ARGV]),
            patch("scaler.entry_points.worker_manager.bootstrap_process"),
            patch("scaler.entry_points.worker_manager.register_event_loop"),
            patch("scaler.worker_manager.proxy.oci.worker_manager.OCIJobWorkerManager") as mock_mgr,
        ):
            mock_mgr.return_value.run.return_value = None
            from scaler.entry_points.worker_manager import main

            main()

        mock_mgr.assert_called_once()
        mock_mgr.return_value.run.assert_called_once()


class TestWorkerSchedulerAddress(unittest.TestCase):
    """Tests for WorkerManagerConfig.advertised_scheduler_address and effective_advertised_scheduler_address."""

    def test_effective_address_falls_back_to_scheduler_address(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager", {}, argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378"]
        )
        self.assertIsNone(config.worker_manager_config.advertised_scheduler_address)
        self.assertEqual(
            config.worker_manager_config.effective_advertised_scheduler_address,
            config.worker_manager_config.scheduler_address,
        )

    def test_advertised_scheduler_address_from_cli(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=[
                "--worker-manager-id",
                "wm-test",
                "tcp://127.0.0.1:6378",
                "--advertised-scheduler-address",
                "tcp://203.0.113.5:6378",
            ],
        )
        self.assertIsNotNone(config.worker_manager_config.advertised_scheduler_address)
        self.assertEqual(
            repr(config.worker_manager_config.effective_advertised_scheduler_address), "tcp://203.0.113.5:6378"
        )
        self.assertEqual(repr(config.worker_manager_config.scheduler_address), "tcp://127.0.0.1:6378")

    def test_advertised_scheduler_address_short_flag(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378", "-asa", "tcp://203.0.113.5:6378"],
        )
        self.assertEqual(
            repr(config.worker_manager_config.effective_advertised_scheduler_address), "tcp://203.0.113.5:6378"
        )

    def test_advertised_scheduler_address_port_zero_takes_the_scheduler_port(self) -> None:
        """An advertised scheduler address naming port 0 keeps its host and takes the scheduler address's port."""
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        config = NativeWorkerManagerConfig.parse_with_section(
            "scaler_worker_manager",
            {},
            argv=["--worker-manager-id", "wm-test", "tcp://127.0.0.1:6378", "-asa", "tcp://203.0.113.5:0"],
        )
        self.assertEqual(
            repr(config.worker_manager_config.effective_advertised_scheduler_address), "tcp://203.0.113.5:6378"
        )

    def test_advertised_scheduler_address_from_toml(self) -> None:
        from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig

        section_data = {
            "type": "native",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "advertised_scheduler_address": "tcp://203.0.113.5:6378",
            "worker_manager_id": "wm-test",
        }
        config = NativeWorkerManagerConfig.parse_with_section("scaler_worker_manager", section_data, argv=[])
        self.assertEqual(
            repr(config.worker_manager_config.effective_advertised_scheduler_address), "tcp://203.0.113.5:6378"
        )


_EKS_BASE_ARGV = [
    "tcp://127.0.0.1:6378",
    "--worker-manager-id",
    "wm-test",
    "--children-address",
    "tcp://0.0.0.0:8516",
    "--eks-cluster",
    "cluster",
    "--deployment-annotation",
    "scaler/worker-manager=wm-test",
]


class TestEKSWorkerManagerConfig(unittest.TestCase):
    """Tests that EKSWorkerManagerConfig parses its fields from CLI and TOML, and refuses what only the pods take."""

    def test_required_fields_and_defaults(self) -> None:
        from scaler.config.section.aws_eks_worker_manager import EKSUnitKind, EKSWorkerManagerConfig

        config = EKSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=_EKS_BASE_ARGV)
        self.assertEqual(config.eks_cluster, "cluster")
        self.assertEqual(config.deployment_annotation_key_and_value(), ("scaler/worker-manager", "wm-test"))
        self.assertEqual(config.namespace, "default")
        self.assertEqual(config.aws_region, "us-east-1")
        self.assertEqual(config.unit_kind, EKSUnitKind.replica)
        self.assertEqual(config.capabilities_annotation, "scaler/capabilities")
        self.assertEqual(config.workers_per_unit_annotation, "scaler/workers-per-unit")
        self.assertEqual(config.scale_down_hysteresis_annotation, "scaler/scale-down-hysteresis-units")
        self.assertIsNone(config.aws_credentials_command)
        self.assertIsNone(config.https_proxy)

    def test_from_toml(self) -> None:
        from scaler.config.section.aws_eks_worker_manager import EKSUnitKind, EKSWorkerManagerConfig

        section_data = {
            "type": "aws_eks",
            "scheduler_address": "tcp://127.0.0.1:6378",
            "worker_manager_id": "wm-test",
            "children_address": "tcp://0.0.0.0:8516",
            "eks_cluster": "cluster",
            "deployment_annotation": "scaler/worker-manager=wm-test",
            "namespace": "scaler",
            "unit_kind": "job",
            "aws_credentials_command": "print-aws-credentials --role scaler",
            "https_proxy": "http://proxy.internal:3128",
            "no_proxy": ".internal,10.0.0.0",
        }
        config = EKSWorkerManagerConfig.parse_with_section("scaler_worker_manager", section_data, argv=[])
        self.assertEqual(config.namespace, "scaler")
        self.assertEqual(config.unit_kind, EKSUnitKind.job)
        self.assertEqual(config.aws_credentials_command, "print-aws-credentials --role scaler")
        self.assertEqual(config.https_proxy, "http://proxy.internal:3128")
        self.assertEqual(config.no_proxy, ".internal,10.0.0.0")

    def test_invalid_combinations_raise(self) -> None:
        from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig

        invalid_options = {
            "an annotation without a value": ["--deployment-annotation", "scaler/worker-manager"],
            "a key without its secret": ["--aws-access-key-id", "AKIA"],
            "a session token without a key": ["--aws-session-token", "token"],
            "a key and a command": [
                "--aws-access-key-id",
                "AKIA",
                "--aws-secret-access-key",
                "secret",
                "--aws-credentials-command",
                "print-aws-credentials",
            ],
            "a worker option of the pods": ["--per-worker-task-queue-size", "4"],
            "the scheduler address of the pods' workers": ["--advertised-scheduler-address", "tcp://scheduler:6378"],
            "the drain timeout of the pods": ["--drain-timeout-seconds", "60"],
            "the telemetry endpoint of the pods": ["--otel-advertised-endpoint", "http://collector:4318"],
        }
        for case, options in invalid_options.items():
            with self.subTest(case), self.assertRaises(ValueError):
                EKSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=[*_EKS_BASE_ARGV, *options])

    def test_the_cluster_name_is_optional(self) -> None:
        from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig

        argv = [option for option in _EKS_BASE_ARGV if option not in ("--eks-cluster", "cluster")]
        self.assertIsNone(EKSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv).eks_cluster)
        with self.assertRaisesRegex(ValueError, "eks_cluster cannot be empty"):
            EKSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=[*argv, "--eks-cluster", ""])

    def test_missing_children_address_raises(self) -> None:
        from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig

        argv = [option for option in _EKS_BASE_ARGV if option not in ("--children-address", "tcp://0.0.0.0:8516")]
        with self.assertRaises(ValueError):
            EKSWorkerManagerConfig.parse_with_section("scaler_worker_manager", {}, argv=argv)
