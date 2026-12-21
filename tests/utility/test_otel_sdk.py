import os
import unittest
from unittest import mock

import boto3
from botocore.stub import Stubber
from opentelemetry import trace
from opentelemetry.instrumentation.botocore import BotocoreInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from scaler.utility import otel, otel_sdk
from scaler.utility.otel import OtelService, ServiceName

AWS_REGION = "us-east-1"


class TestAWSAPICallSpans(unittest.TestCase):
    def test_each_boto3_call_is_a_span_under_the_current_span(self) -> None:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))

        otel_sdk.instrument_aws_api_calls()
        self.addCleanup(BotocoreInstrumentor().uninstrument)

        client = boto3.client("ec2", region_name=AWS_REGION, aws_access_key_id="test", aws_secret_access_key="test")
        # the instrumentor takes its tracer from the global provider at the first call
        with (
            mock.patch.object(trace, "get_tracer_provider", return_value=provider),
            Stubber(client) as stubber,
            provider.get_tracer(__name__).start_as_current_span("create_unit") as parent,
        ):
            stubber.add_response("describe_instances", {"Reservations": []})
            client.describe_instances()

        (call,) = [span for span in exporter.get_finished_spans() if span.name == "EC2.DescribeInstances"]
        assert call.parent is not None and call.attributes is not None
        self.assertEqual(call.parent.span_id, parent.get_span_context().span_id)
        self.assertEqual(call.attributes["rpc.method"], "DescribeInstances")

    def test_only_a_worker_manager_instruments_its_aws_calls(self) -> None:
        for service_name, expected_calls in [(ServiceName.WORKER_MANAGER, 1), (ServiceName.WORKER, 0)]:
            with (
                mock.patch.dict(os.environ, {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4318"}),
                mock.patch.object(otel, "_installed_sdk", None),
                mock.patch.object(otel_sdk, "install_sdk"),
                mock.patch.object(otel_sdk, "attach_log_handler"),
                mock.patch.object(otel_sdk, "instrument_aws_api_calls") as instrument,
            ):
                otel.configure_otel(OtelService(service_name), "INFO")
            self.assertEqual(instrument.call_count, expected_calls, service_name)


class TestOTLPEndpointOverride(unittest.TestCase):
    def test_a_configured_endpoint_replaces_the_environment_for_the_process_and_its_children(self) -> None:
        """otel_endpoint turns export on without the variable, and sets it for the processes this one starts."""
        with (
            mock.patch.dict(os.environ),
            mock.patch.object(otel, "_installed_sdk", None),
            mock.patch.object(otel_sdk, "install_sdk") as install_sdk,
            mock.patch.object(otel_sdk, "attach_log_handler"),
        ):
            os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)
            service = OtelService(ServiceName.SCHEDULER, otel_endpoint="http://collector:4318")
            otel.configure_otel(service, "INFO")
            self.assertEqual(os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"], "http://collector:4318")
        install_sdk.assert_called_once()
