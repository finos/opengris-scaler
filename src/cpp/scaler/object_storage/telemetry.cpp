#include "scaler/object_storage/telemetry.h"

#include <uv.h>

#include <algorithm>
#include <cstdio>
#include <string_view>
#include <vector>

#include "opentelemetry/baggage/baggage.h"
#include "opentelemetry/baggage/baggage_context.h"
#include "opentelemetry/baggage/propagation/baggage_propagator.h"
#include "opentelemetry/context/propagation/text_map_propagator.h"
#include "opentelemetry/exporters/otlp/otlp_http_exporter_factory.h"
#include "opentelemetry/exporters/otlp/otlp_http_log_record_exporter_factory.h"
#include "opentelemetry/exporters/otlp/otlp_http_metric_exporter_factory.h"
#include "opentelemetry/sdk/logs/batch_log_record_processor_factory.h"
#include "opentelemetry/sdk/logs/batch_log_record_processor_options.h"
#include "opentelemetry/sdk/logs/logger_provider_factory.h"
#include "opentelemetry/sdk/metrics/aggregation/aggregation_config.h"
#include "opentelemetry/sdk/metrics/export/periodic_exporting_metric_reader_factory.h"
#include "opentelemetry/sdk/metrics/export/periodic_exporting_metric_reader_options.h"
#include "opentelemetry/sdk/metrics/meter_provider_factory.h"
#include "opentelemetry/sdk/metrics/view/instrument_selector_factory.h"
#include "opentelemetry/sdk/metrics/view/meter_selector_factory.h"
#include "opentelemetry/sdk/metrics/view/view_factory.h"
#include "opentelemetry/sdk/metrics/view/view_registry_factory.h"
#include "opentelemetry/sdk/resource/resource.h"
#include "opentelemetry/sdk/trace/batch_span_processor_factory.h"
#include "opentelemetry/sdk/trace/batch_span_processor_options.h"
#include "opentelemetry/sdk/trace/samplers/always_on.h"
#include "opentelemetry/sdk/trace/samplers/parent.h"
#include "opentelemetry/sdk/trace/tracer_provider_factory.h"
#include "opentelemetry/trace/propagation/http_trace_context.h"
#include "scaler/object_storage/constants.h"
#include "scaler/object_storage/semantic_conventions.h"

namespace scaler {
namespace object_storage {

namespace {

using RequestType = scaler::protocol::ObjectRequestHeader::ObjectRequestType;

// The W3C headers of a request, read by the trace context and baggage propagators.
class TraceContextCarrier: public opentelemetry::context::propagation::TextMapCarrier {
public:
    explicit TraceContextCarrier(const TraceContext& traceContext): _traceContext {traceContext}
    {
    }

    opentelemetry::nostd::string_view Get(opentelemetry::nostd::string_view key) const noexcept override
    {
        if (key == "traceparent") {
            return _traceContext.traceparent;
        }
        if (key == "tracestate") {
            return _traceContext.tracestate;
        }
        if (key == "baggage") {
            return _traceContext.baggage;
        }
        return "";
    }

    void Set(opentelemetry::nostd::string_view, opentelemetry::nostd::string_view) noexcept override
    {
    }

private:
    const TraceContext& _traceContext;
};

std::string_view requestTypeName(RequestType requestType)
{
    switch (requestType) {
        case RequestType::SET_OBJECT: return "setObject";
        case RequestType::GET_OBJECT: return "getObject";
        case RequestType::DELETE_OBJECT: return "deleteObject";
        case RequestType::DUPLICATE_OBJECT_I_D: return "duplicateObjectID";
        case RequestType::INFO_GET_TOTAL: return "infoGetTotal";
        case RequestType::TELEMETRY_GET: return "telemetryGet";
    }
    return "unknown";
}

std::optional<const char*> spanName(RequestType requestType)
{
    switch (requestType) {
        case RequestType::SET_OBJECT: return setSpan;
        case RequestType::GET_OBJECT: return getSpan;
        case RequestType::DELETE_OBJECT: return deleteSpan;
        case RequestType::DUPLICATE_OBJECT_I_D: return duplicateSpan;
        default: return std::nullopt;
    }
}

// The object ID as Python's ObjectID.hex() prints it: its four big-endian fields in order.
std::string objectIDHex(const ObjectID& objectID)
{
    std::string hex(64, '0');
    for (size_t field_i = 0; field_i < 4; ++field_i) {
        std::snprintf(hex.data() + field_i * 16, 17, "%016llx", static_cast<unsigned long long>(objectID[field_i]));
    }
    return hex;
}

opentelemetry::logs::Severity severity(scaler::ymq::Logger::LoggingLevel level)
{
    using Level = scaler::ymq::Logger::LoggingLevel;
    switch (level) {
        case Level::critical: return opentelemetry::logs::Severity::kFatal;
        case Level::error: return opentelemetry::logs::Severity::kError;
        case Level::warning: return opentelemetry::logs::Severity::kWarn;
        case Level::info: return opentelemetry::logs::Severity::kInfo;
        case Level::debug: return opentelemetry::logs::Severity::kDebug;
        case Level::notset: return opentelemetry::logs::Severity::kInvalid;
    }
    return opentelemetry::logs::Severity::kInvalid;
}

void observeCount(opentelemetry::metrics::ObserverResult result, void* state)
{
    auto value = static_cast<int64_t>(static_cast<std::atomic<uint64_t>*>(state)->load());
    opentelemetry::nostd::get<opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObserverResultT<int64_t>>>(
        result)
        ->Observe(value);
}

void observeOldestPending(opentelemetry::metrics::ObserverResult result, void* state)
{
    auto ticks   = static_cast<std::atomic<int64_t>*>(state)->load();
    auto waited  = ticks == 0 ?
                       std::chrono::steady_clock::duration::zero() :
                       std::chrono::steady_clock::now().time_since_epoch() - std::chrono::steady_clock::duration(ticks);
    auto seconds = std::chrono::duration<double>(waited).count();
    opentelemetry::nostd::get<opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObserverResultT<double>>>(result)
        ->Observe(seconds);
}

}  // namespace

RequestTiming RequestTiming::now()
{
    RequestTiming timing;
    timing.arrivedAt       = std::chrono::steady_clock::now();
    timing.arrivedAtSystem = std::chrono::system_clock::now();
    return timing;
}

ObjectStorageTelemetry::ObjectStorageTelemetry(
    std::optional<TelemetryConfig> config, scaler::ymq::Logger::LoggingLevel logLevel)
    : _config {std::move(config)}, _logLevel {logLevel}
{
    if (_config && _config->exportsDirectly) {
        install(nullptr);
    }
}

ObjectStorageTelemetry::~ObjectStorageTelemetry()
{
    // a relaying server's last batches stay in its buffer, as nobody pulls them anymore
    flush();
}

void ObjectStorageTelemetry::flush()
{
    if (_tracerProvider) {
        _tracerProvider->ForceFlush();
    }
    if (_meterProvider) {
        _meterProvider->ForceFlush();
    }
    if (_loggerProvider) {
        _loggerProvider->ForceFlush();
    }
}

void ObjectStorageTelemetry::startRequest(const ObjectRequestHeader& header, RequestTiming& timing)
{
    auto name = spanName(header.requestType);
    if (!_tracer || !name || header.traceContext.traceparent.empty()) {
        return;
    }

    TraceContextCarrier carrier {header.traceContext};
    opentelemetry::context::Context context;
    context = opentelemetry::trace::propagation::HttpTraceContext().Extract(carrier, context);
    context = opentelemetry::baggage::propagation::BaggagePropagator().Extract(carrier, context);

    opentelemetry::trace::StartSpanOptions options;
    options.parent            = context;
    options.kind              = opentelemetry::trace::SpanKind::kServer;
    options.start_system_time = opentelemetry::common::SystemTimestamp(timing.arrivedAtSystem);
    options.start_steady_time = opentelemetry::common::SteadyTimestamp(timing.arrivedAt);

    timing.span = _tracer->StartSpan(*name, {{objectIDAttribute, objectIDHex(header.objectID)}}, options);

    // every span of a task carries its baggage, as the Python processes' BaggageSpanProcessor copies it
    opentelemetry::baggage::GetBaggage(context)->GetAllEntries(
        [&timing](opentelemetry::nostd::string_view key, opentelemetry::nostd::string_view value) {
            timing.span->SetAttribute(key, value);
            return true;
        });
}

void ObjectStorageTelemetry::setCurrentRequest(const RequestTiming& timing)
{
    _currentRequest = timing.span ? timing.span->GetContext() : opentelemetry::trace::SpanContext::GetInvalid();
}

void ObjectStorageTelemetry::endRequest(const ObjectRequestHeader& header, RequestTiming& timing, uint64_t payloadBytes)
{
    if (timing.span) {
        timing.span->SetAttribute(payloadBytesAttribute, payloadBytes);
        timing.span->End();
        timing.span = nullptr;
    }

    if (!_requests) {
        return;
    }

    std::map<std::string, std::string> attributes {
        {requestTypeAttribute, std::string(requestTypeName(header.requestType))}};
    _requests->Add(1, attributes);
    _requestBytes->Add(payloadBytes, attributes);
    _requestDuration->Record(
        std::chrono::duration<double>(std::chrono::steady_clock::now() - timing.arrivedAt).count(),
        attributes,
        opentelemetry::context::Context {});
}

void ObjectStorageTelemetry::setTotals(const StorageTotals& totals)
{
    _objects.store(totals.objects);
    _uniqueObjects.store(totals.uniqueObjects);
    _bytes.store(totals.bytes);
    _pendingRequests.store(totals.pendingRequests);
    _pendingObjects.store(totals.pendingObjects);
    _oldestPendingSinceTicks.store(
        totals.oldestPendingSince ? totals.oldestPendingSince->time_since_epoch().count() : 0);
}

RelayBuffer::Taken ObjectStorageTelemetry::takeRelayed()
{
    if (!_config || _config->exportsDirectly) {
        return {};
    }
    if (!_relayBuffer) {
        _relayBuffer = std::make_shared<RelayBuffer>();
        install(_relayBuffer);
    }
    return _relayBuffer->take();
}

void ObjectStorageTelemetry::install(std::shared_ptr<RelayBuffer> relayBuffer)
{
    opentelemetry::sdk::resource::ResourceAttributes attributes;
    for (const auto& [key, value]: _config->resourceAttributes) {
        attributes.SetAttribute(key, value);
    }
    attributes.SetAttribute("process.pid", static_cast<int64_t>(uv_os_getpid()));
    auto resource = opentelemetry::sdk::resource::Resource::Create(attributes);

    std::unique_ptr<opentelemetry::sdk::trace::SpanExporter> spanExporter;
    std::unique_ptr<opentelemetry::sdk::metrics::PushMetricExporter> metricExporter;
    std::unique_ptr<opentelemetry::sdk::logs::LogRecordExporter> logExporter;
    if (relayBuffer) {
        spanExporter   = std::make_unique<RelaySpanExporter>(relayBuffer);
        metricExporter = std::make_unique<RelayMetricExporter>(relayBuffer);
        logExporter    = std::make_unique<RelayLogExporter>(relayBuffer);
    } else {
        // the OTLP/HTTP exporters read OTEL_EXPORTER_OTLP_* themselves
        spanExporter   = opentelemetry::exporter::otlp::OtlpHttpExporterFactory::Create();
        metricExporter = opentelemetry::exporter::otlp::OtlpHttpMetricExporterFactory::Create();
        logExporter    = opentelemetry::exporter::otlp::OtlpHttpLogRecordExporterFactory::Create();
    }

    // every span the server starts has a parent, so it follows the requester's sampling decision
    _tracerProvider = opentelemetry::sdk::trace::TracerProviderFactory::Create(
        opentelemetry::sdk::trace::BatchSpanProcessorFactory::Create(
            std::move(spanExporter), opentelemetry::sdk::trace::BatchSpanProcessorOptions {}),
        resource,
        std::make_unique<opentelemetry::sdk::trace::ParentBasedSampler>(
            std::make_shared<opentelemetry::sdk::trace::AlwaysOnSampler>()));
    _tracer = _tracerProvider->GetTracer(tracerName);

    auto views           = opentelemetry::sdk::metrics::ViewRegistryFactory::Create();
    auto durationBuckets = std::make_shared<opentelemetry::sdk::metrics::HistogramAggregationConfig>();
    durationBuckets->boundaries_ =
        std::vector<double>(std::begin(requestDurationBoundsSeconds), std::end(requestDurationBoundsSeconds));
    views->AddView(
        opentelemetry::sdk::metrics::InstrumentSelectorFactory::Create(
            opentelemetry::sdk::metrics::InstrumentType::kHistogram, requestDurationMetric, "s"),
        opentelemetry::sdk::metrics::MeterSelectorFactory::Create(meterName, "", ""),
        opentelemetry::sdk::metrics::ViewFactory::Create(
            requestDurationMetric, "", opentelemetry::sdk::metrics::AggregationType::kHistogram, durationBuckets));
    _meterProvider = opentelemetry::sdk::metrics::MeterProviderFactory::Create(std::move(views), resource);
    // The options read OTEL_METRIC_EXPORT_INTERVAL and OTEL_METRIC_EXPORT_TIMEOUT, but the reader falls back to a 60 s
    // interval unless the timeout is shorter: an interval under the 30 s default timeout would be ignored.
    opentelemetry::sdk::metrics::PeriodicExportingMetricReaderOptions readerOptions;
    readerOptions.export_timeout_millis =
        std::min(readerOptions.export_timeout_millis, readerOptions.export_interval_millis / 2);
    _meterProvider->AddMetricReader(
        opentelemetry::sdk::metrics::PeriodicExportingMetricReaderFactory::Create(
            std::move(metricExporter), readerOptions));

    auto meter    = _meterProvider->GetMeter(meterName);
    _requests     = meter->CreateUInt64Counter(requestsMetric, "requests answered, per request type");
    _requestBytes = meter->CreateUInt64Counter(
        requestBytesMetric, "object bytes a request carried in or out, per request type", "By");
    _requestDuration = meter->CreateDoubleHistogram(
        requestDurationMetric, "from a request's arrival to its answer, waits for an object included", "s");
    addGauge(objectsMetric, "object IDs the server holds", "{object}", _objects);
    addGauge(uniqueObjectsMetric, "distinct payloads behind those object IDs", "{object}", _uniqueObjects);
    addGauge(bytesMetric, "bytes the server holds", "By", _bytes);
    addGauge(pendingRequestsMetric, "requests waiting for an object not set yet", "{request}", _pendingRequests);
    addGauge(pendingObjectsMetric, "distinct objects those requests wait for", "{object}", _pendingObjects);
    addOldestPendingGauge();

    _loggerProvider = opentelemetry::sdk::logs::LoggerProviderFactory::Create(
        opentelemetry::sdk::logs::BatchLogRecordProcessorFactory::Create(
            std::move(logExporter), opentelemetry::sdk::logs::BatchLogRecordProcessorOptions {}),
        resource);
    _logger = _loggerProvider->GetLogger(loggerName, loggerName);
}

bool ObjectStorageTelemetry::relays() const
{
    return _config && !_config->exportsDirectly;
}

bool ObjectStorageTelemetry::isRecording() const
{
    return _tracer != nullptr;
}

void ObjectStorageTelemetry::emitLog(scaler::ymq::Logger::LoggingLevel level, const std::string& message)
{
    _logger->EmitLogRecord(severity(level), message, _currentRequest);
}

void ObjectStorageTelemetry::addGauge(
    const char* name, const char* description, const char* unit, std::atomic<uint64_t>& value)
{
    auto gauge = _meterProvider->GetMeter(meterName)->CreateInt64ObservableGauge(name, description, unit);
    gauge->AddCallback(observeCount, &value);
    _gauges.push_back(std::move(gauge));
}

void ObjectStorageTelemetry::addOldestPendingGauge()
{
    auto gauge = _meterProvider->GetMeter(meterName)->CreateDoubleObservableGauge(
        oldestPendingMetric, "how long the oldest of those requests has waited", "s");
    gauge->AddCallback(observeOldestPending, &_oldestPendingSinceTicks);
    _gauges.push_back(std::move(gauge));
}

};  // namespace object_storage
};  // namespace scaler
