import os
import tempfile
import unittest
from typing import Optional
from unittest import mock

from opentelemetry import context, trace
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

from scaler.config.common.cloud_children import CloudChildrenConfig
from scaler.config.common.worker_manager import WorkerManagerConfig
from scaler.config.constants import NO_LIMIT
from scaler.config.types.address import AddressConfig
from scaler.utility.identifiers import WorkerManagerID
from scaler.worker_manager.cloud.child_command import (
    check_unit_requirements_support_otel,
    child_link_arguments,
    load_requirements_content,
    unit_environment,
)

CREATE_UNIT_TRACE_ID = 0x0123456789ABCDEF0123456789ABCDEF
CREATE_UNIT_SPAN_ID = 0x0123456789ABCDEF

MANAGER_EXPORTER_ENVIRONMENT = {
    "OTEL_EXPORTER_OTLP_ENDPOINT": "http://10.0.0.9:4318",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://10.0.0.9:4318/v1/traces",
    "OTEL_EXPORTER_OTLP_HEADERS": "authorization=Bearer token",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS": "authorization=Bearer traces-token",
    "OTEL_EXPORTER_OTLP_CERTIFICATE": "/etc/collector/ca.pem",
    "OTEL_EXPORTER_OTLP_CLIENT_KEY": "/etc/collector/client.key",
    "OTEL_EXPORTER_OTLP_TIMEOUT": "5000",
    "OTEL_EXPORTER_OTLP_COMPRESSION": "gzip",
    "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
    "OTEL_TRACES_SAMPLER": "parentbased_always_on",
}


def _manager_config(**fields: object) -> WorkerManagerConfig:
    return WorkerManagerConfig(
        scheduler_address=AddressConfig.from_string("tcp://127.0.0.1:6378"),
        worker_manager_id=WorkerManagerID(b"wm"),
        **fields,  # type: ignore[arg-type]
    )


class TestLoadRequirementsContent(unittest.TestCase):
    def test_returns_literal_string(self) -> None:
        content = load_requirements_content("opengris-scaler>=1.0\nboto3\n")
        self.assertEqual(content, "opengris-scaler>=1.0\nboto3\n")

    def test_reads_valid_file(self) -> None:
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("opengris-scaler\n")
            path = f.name
        try:
            content = load_requirements_content(path)
            self.assertEqual(content, "opengris-scaler\n")
        finally:
            os.unlink(path)

    def test_returns_literal_string_when_path_does_not_exist(self) -> None:
        content = load_requirements_content("/nonexistent/requirements.txt")
        self.assertEqual(content, "/nonexistent/requirements.txt")


class TestChildLinkArguments(unittest.TestCase):
    BOUND_ADDRESS = "tcp://172.31.8.78:8518"
    ADVERTISED_ADDRESS = "tcp://34.228.81.179:8518"
    DRAIN_TIMEOUT_SECONDS = 120
    UNIT_TIMEOUT_SECONDS = 3600

    def _arguments(self, advertised_children_address: Optional[str]) -> str:
        cloud_children_config = CloudChildrenConfig(
            advertised_children_address=(
                AddressConfig.from_string(advertised_children_address) if advertised_children_address else None
            )
        )
        return child_link_arguments(
            AddressConfig.from_string(self.BOUND_ADDRESS),
            cloud_children_config,
            "unit-1",
            4,
            self.DRAIN_TIMEOUT_SECONDS,
            self.UNIT_TIMEOUT_SECONDS,
        )

    def test_units_dial_advertised_children_address(self) -> None:
        """Units behind NAT dial the advertised address, not the address the manager binds."""
        arguments = self._arguments(self.ADVERTISED_ADDRESS)
        self.assertIn(f"--parent-address {self.ADVERTISED_ADDRESS} ", arguments)

    def test_units_dial_children_address_without_advertised_address(self) -> None:
        """Without an advertised address, units dial the address the manager binds."""
        arguments = self._arguments(None)
        self.assertIn(f"--parent-address {self.BOUND_ADDRESS} ", arguments)

    def test_an_advertised_address_naming_port_0_takes_the_bound_port(self) -> None:
        """Behind 1:1 NAT, an advertised address naming port 0 takes the port the manager bound."""
        arguments = self._arguments("tcp://34.228.81.179:0")
        self.assertIn("--parent-address tcp://34.228.81.179:8518 ", arguments)

    def test_the_child_waits_for_a_silent_parent_as_long_as_the_parent_waits_for_it(self) -> None:
        arguments = self._arguments(None)
        self.assertIn(f"--unit-timeout-seconds {self.UNIT_TIMEOUT_SECONDS} ", arguments)

    def __child_drain_timeout(self, drain_timeout_seconds: int) -> str:
        arguments = child_link_arguments(
            AddressConfig.from_string(self.BOUND_ADDRESS),
            CloudChildrenConfig(),
            "unit-1",
            4,
            drain_timeout_seconds,
            self.UNIT_TIMEOUT_SECONDS,
        )
        return arguments.split("--drain-timeout-seconds ")[1]

    def test_the_child_drains_with_the_parent_drain_timeout(self) -> None:
        """The workers on a cloud resource get the configured drain timeout, whatever its value."""
        for drain_timeout_seconds in (NO_LIMIT, 0, 20, 300):
            self.assertEqual(self.__child_drain_timeout(drain_timeout_seconds), str(drain_timeout_seconds))


class TestUnitEnvironment(unittest.TestCase):
    def test_a_unit_gets_the_managers_otel_settings_but_not_its_endpoint_and_the_create_unit_trace(self) -> None:
        """A unit starts with its manager's OTEL_ settings and trace, but no endpoint: it relays to the manager."""
        create_unit = SpanContext(
            trace_id=CREATE_UNIT_TRACE_ID, span_id=CREATE_UNIT_SPAN_ID, is_remote=False, trace_flags=TraceFlags(1)
        )
        manager_environment = {
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318",
            "OTEL_TRACES_SAMPLER": "parentbased_always_on",
            "UNRELATED": "x",
        }
        token = context.attach(trace.set_span_in_context(NonRecordingSpan(create_unit)))
        try:
            with mock.patch.dict(os.environ, manager_environment, clear=True):
                environment = unit_environment(_manager_config())
        finally:
            context.detach(token)

        self.assertNotIn("OTEL_EXPORTER_OTLP_ENDPOINT", environment)
        self.assertEqual(environment["OTEL_TRACES_SAMPLER"], "parentbased_always_on")
        self.assertNotIn("UNRELATED", environment)
        self.assertEqual(environment["TRACEPARENT"], f"00-{CREATE_UNIT_TRACE_ID:032x}-{CREATE_UNIT_SPAN_ID:016x}-01")

    def test_a_worker_endpoint_replaces_the_managers_endpoint(self) -> None:
        """Units behind NAT export to the worker endpoint, not to the address this manager uses."""
        worker_manager_config = _manager_config(otel_advertised_endpoint="http://203.0.113.7:4318")
        with mock.patch.dict(os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4318"}, clear=True):
            self.assertEqual(
                unit_environment(worker_manager_config)["OTEL_EXPORTER_OTLP_ENDPOINT"], "http://203.0.113.7:4318"
            )

    def test_a_relaying_unit_gets_no_collector_address_or_credentials(self) -> None:
        """A relaying unit never reads the exporter settings, so the collector token stays with the manager."""
        with mock.patch.dict(os.environ, MANAGER_EXPORTER_ENVIRONMENT, clear=True):
            environment = unit_environment(_manager_config())

        self.assertEqual(environment, {"OTEL_TRACES_SAMPLER": "parentbased_always_on"})

    def test_an_exporting_unit_gets_the_collectors_credentials_and_transport_but_not_the_managers_addresses(
        self,
    ) -> None:
        """otel_advertised_endpoint is the manager's collector seen from the unit: same credentials, other address."""
        worker_manager_config = _manager_config(otel_advertised_endpoint="http://203.0.113.7:4318")
        with mock.patch.dict(os.environ, MANAGER_EXPORTER_ENVIRONMENT, clear=True):
            environment = unit_environment(worker_manager_config)

        self.assertEqual(
            environment,
            {
                "OTEL_EXPORTER_OTLP_ENDPOINT": "http://203.0.113.7:4318",
                "OTEL_EXPORTER_OTLP_HEADERS": "authorization=Bearer token",
                "OTEL_EXPORTER_OTLP_TIMEOUT": "5000",
                "OTEL_EXPORTER_OTLP_COMPRESSION": "gzip",
                "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
                "OTEL_TRACES_SAMPLER": "parentbased_always_on",
            },
        )

    def test_a_unit_started_outside_a_trace_gets_no_trace_context(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(unit_environment(_manager_config()), {})


class TestUnitRequirementsSupportOtel(unittest.TestCase):
    def test_units_relaying_to_an_exporting_manager_without_the_otel_extra_fail_at_start(self) -> None:
        """A manager whose units would relay to it without the SDK refuses to start, rather than lose telemetry."""
        with mock.patch.dict(os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318"}):
            with self.assertRaisesRegex(ValueError, r"opengris-scaler\[otel\]"):
                check_unit_requirements_support_otel("opengris-scaler[aws]==2.9.0\nnumpy\n", _manager_config())

    def test_units_with_relay_off_need_no_extra_even_under_an_exporting_manager(self) -> None:
        with mock.patch.dict(os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318"}):
            check_unit_requirements_support_otel("opengris-scaler==2.9.0\n", _manager_config(otel_relay=False))

    def test_the_otel_or_all_extra_satisfies_the_check(self) -> None:
        with mock.patch.dict(os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4318"}):
            check_unit_requirements_support_otel("opengris-scaler[aws, otel]>=2.9\n", _manager_config())
            check_unit_requirements_support_otel(
                "opengris_scaler[all] @ git+https://github.com/x/y.git\n", _manager_config(otel_relay=True)
            )

    def test_a_worker_endpoint_alone_makes_units_export(self) -> None:
        worker_manager_config = _manager_config(otel_advertised_endpoint="http://203.0.113.7:4318")
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                check_unit_requirements_support_otel("opengris-scaler==2.9.0\n", worker_manager_config)

    def test_units_that_do_not_export_need_no_extra(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            check_unit_requirements_support_otel("opengris-scaler==2.9.0\n", _manager_config())
