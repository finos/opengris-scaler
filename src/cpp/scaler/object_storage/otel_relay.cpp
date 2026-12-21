#include "scaler/object_storage/otel_relay.h"

#include <utility>

#include "opentelemetry/exporters/otlp/otlp_log_recordable.h"
#include "opentelemetry/exporters/otlp/otlp_metric_utils.h"
#include "opentelemetry/exporters/otlp/otlp_recordable.h"
#include "opentelemetry/exporters/otlp/otlp_recordable_utils.h"
#include "opentelemetry/proto/collector/logs/v1/logs_service.pb.h"
#include "opentelemetry/proto/collector/metrics/v1/metrics_service.pb.h"
#include "opentelemetry/proto/collector/trace/v1/trace_service.pb.h"
#include "scaler/object_storage/constants.h"

namespace scaler {
namespace object_storage {

using Signal = scaler::protocol::OtelBatch::Signal;

void RelayBuffer::push(Signal signal, std::string payload)
{
    std::lock_guard lock {_mutex};
    if (_batches.size() >= otelRelayBufferCapacity) {
        ++_dropped;
        return;
    }
    _batches.push_back({signal, std::move(payload)});
}

RelayBuffer::Taken RelayBuffer::take()
{
    std::lock_guard lock {_mutex};
    Taken taken {std::move(_batches), _dropped};
    _batches = {};
    _dropped = 0;
    return taken;
}

OtelRelaySpanExporter::OtelRelaySpanExporter(std::shared_ptr<RelayBuffer> buffer): _buffer {std::move(buffer)}
{
}

std::unique_ptr<opentelemetry::sdk::trace::Recordable> OtelRelaySpanExporter::MakeRecordable() noexcept
{
    return std::make_unique<opentelemetry::exporter::otlp::OtlpRecordable>();
}

opentelemetry::sdk::common::ExportResult OtelRelaySpanExporter::Export(
    const opentelemetry::nostd::span<std::unique_ptr<opentelemetry::sdk::trace::Recordable>>& spans) noexcept
{
    opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest request;
    opentelemetry::exporter::otlp::OtlpRecordableUtils::PopulateRequest(spans, &request);
    _buffer->push(Signal::TRACES, request.SerializeAsString());
    return opentelemetry::sdk::common::ExportResult::kSuccess;
}

bool OtelRelaySpanExporter::ForceFlush(std::chrono::microseconds) noexcept
{
    return true;
}

bool OtelRelaySpanExporter::Shutdown(std::chrono::microseconds) noexcept
{
    return true;
}

OtelRelayMetricExporter::OtelRelayMetricExporter(std::shared_ptr<RelayBuffer> buffer): _buffer {std::move(buffer)}
{
}

opentelemetry::sdk::common::ExportResult OtelRelayMetricExporter::Export(
    const opentelemetry::sdk::metrics::ResourceMetrics& data) noexcept
{
    opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceRequest request;
    opentelemetry::exporter::otlp::OtlpMetricUtils::PopulateRequest(data, &request);
    _buffer->push(Signal::METRICS, request.SerializeAsString());
    return opentelemetry::sdk::common::ExportResult::kSuccess;
}

// cumulative, as the Python SDK and the OTLP exporter default to
opentelemetry::sdk::metrics::AggregationTemporality OtelRelayMetricExporter::GetAggregationTemporality(
    opentelemetry::sdk::metrics::InstrumentType) const noexcept
{
    return opentelemetry::sdk::metrics::AggregationTemporality::kCumulative;
}

bool OtelRelayMetricExporter::ForceFlush(std::chrono::microseconds) noexcept
{
    return true;
}

bool OtelRelayMetricExporter::Shutdown(std::chrono::microseconds) noexcept
{
    return true;
}

OtelRelayLogExporter::OtelRelayLogExporter(std::shared_ptr<RelayBuffer> buffer): _buffer {std::move(buffer)}
{
}

std::unique_ptr<opentelemetry::sdk::logs::Recordable> OtelRelayLogExporter::MakeRecordable() noexcept
{
    return std::make_unique<opentelemetry::exporter::otlp::OtlpLogRecordable>();
}

opentelemetry::sdk::common::ExportResult OtelRelayLogExporter::Export(
    const opentelemetry::nostd::span<std::unique_ptr<opentelemetry::sdk::logs::Recordable>>& records) noexcept
{
    opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest request;
    opentelemetry::exporter::otlp::OtlpRecordableUtils::PopulateRequest(records, &request);
    _buffer->push(Signal::LOGS, request.SerializeAsString());
    return opentelemetry::sdk::common::ExportResult::kSuccess;
}

bool OtelRelayLogExporter::ForceFlush(std::chrono::microseconds) noexcept
{
    return true;
}

bool OtelRelayLogExporter::Shutdown(std::chrono::microseconds) noexcept
{
    return true;
}

};  // namespace object_storage
};  // namespace scaler
