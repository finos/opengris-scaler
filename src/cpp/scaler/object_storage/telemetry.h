#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <utility>

#include "opentelemetry/logs/logger.h"
#include "opentelemetry/metrics/async_instruments.h"
#include "opentelemetry/metrics/sync_instruments.h"
#include "opentelemetry/sdk/logs/logger_provider.h"
#include "opentelemetry/sdk/metrics/meter_provider.h"
#include "opentelemetry/sdk/trace/tracer_provider.h"
#include "opentelemetry/trace/span.h"
#include "opentelemetry/trace/tracer.h"
#include "scaler/logging/logging.h"
#include "scaler/object_storage/message.h"
#include "scaler/object_storage/telemetry_relay.h"

namespace scaler {
namespace object_storage {

// How the server exports, decided by the Python process that starts it.
struct TelemetryConfig {
    // service.name and the attributes every Scaler process sets on its resource
    std::map<std::string, std::string> resourceAttributes;
    // OTEL_EXPORTER_OTLP_ENDPOINT is set: export over OTLP/HTTP; otherwise relay, from the scheduler's first pull
    bool exportsDirectly;
};

// What the server holds, which the gauges read from the metric reader's thread.
struct StorageTotals {
    uint64_t objects;
    uint64_t uniqueObjects;
    uint64_t bytes;
    uint64_t pendingRequests;
    uint64_t pendingObjects;
    std::optional<std::chrono::steady_clock::time_point> oldestPendingSince;
};

// When a request arrived, and the span of a traced request, which endRequest ends.
struct RequestTiming {
    std::chrono::steady_clock::time_point arrivedAt;
    std::chrono::system_clock::time_point arrivedAtSystem;
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> span;

    static RequestTiming now();
};

// The server's spans, metrics, and logs. Every call but the gauges' callbacks runs on the server's thread, and each is
// a no-op until the SDK is installed: at construction with an endpoint, at the scheduler's first pull without one.
class ObjectStorageTelemetry {
public:
    using RequestType = scaler::protocol::ObjectRequestHeader::ObjectRequestType;

    ObjectStorageTelemetry(std::optional<TelemetryConfig> config, scaler::ymq::Logger::LoggingLevel logLevel);
    ~ObjectStorageTelemetry();

    ObjectStorageTelemetry(const ObjectStorageTelemetry&)            = delete;
    ObjectStorageTelemetry& operator=(const ObjectStorageTelemetry&) = delete;

    // Starts the span of a request that carries a trace context, from when it arrived.
    void startRequest(const ObjectRequestHeader& header, RequestTiming& timing);

    // The request whose span the log records belong to until the next call; an untraced request clears it.
    void setCurrentRequest(const RequestTiming& timing);

    // Records an answered request, and ends its span.
    void endRequest(const ObjectRequestHeader& header, RequestTiming& timing, uint64_t payloadBytes);

    void setTotals(const StorageTotals& totals);

    template <typename... Args>
    void log(scaler::ymq::Logger::LoggingLevel level, Args&&... args)
    {
        if (!_logger || level > _logLevel) {
            return;
        }
        std::ostringstream message;
        (message << ... << std::forward<Args>(args));
        emitLog(level, message.str());
    }

    // The batches buffered for the scheduler; the first call installs the SDK of a server that relays.
    RelayBuffer::Taken takeRelayed();

    bool isRecording() const;

    // Hands every finished span, metric, and log record to the exporters.
    void flush();

    // False when the server exports by itself, or not at all: nothing will ever be buffered for the scheduler.
    bool relays() const;

private:
    std::optional<TelemetryConfig> _config;
    scaler::ymq::Logger::LoggingLevel _logLevel;
    std::shared_ptr<RelayBuffer> _relayBuffer;

    // read by the gauges' callbacks, so declared before the providers that run them, and destroyed after
    std::atomic<uint64_t> _objects {0};
    std::atomic<uint64_t> _uniqueObjects {0};
    std::atomic<uint64_t> _bytes {0};
    std::atomic<uint64_t> _pendingRequests {0};
    std::atomic<uint64_t> _pendingObjects {0};
    // steady_clock ticks since its epoch, 0 when nothing is pending
    std::atomic<int64_t> _oldestPendingSinceTicks {0};

    std::shared_ptr<opentelemetry::sdk::trace::TracerProvider> _tracerProvider;
    std::shared_ptr<opentelemetry::sdk::metrics::MeterProvider> _meterProvider;
    std::shared_ptr<opentelemetry::sdk::logs::LoggerProvider> _loggerProvider;

    opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer> _tracer;
    opentelemetry::nostd::shared_ptr<opentelemetry::logs::Logger> _logger;
    opentelemetry::trace::SpanContext _currentRequest {opentelemetry::trace::SpanContext::GetInvalid()};
    opentelemetry::nostd::unique_ptr<opentelemetry::metrics::Counter<uint64_t>> _requests;
    opentelemetry::nostd::unique_ptr<opentelemetry::metrics::Counter<uint64_t>> _requestBytes;
    opentelemetry::nostd::unique_ptr<opentelemetry::metrics::Histogram<double>> _requestDuration;
    std::vector<opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObservableInstrument>> _gauges;

    // Installs the SDK, exporting into `relayBuffer`, or over OTLP/HTTP when it is null.
    void install(std::shared_ptr<RelayBuffer> relayBuffer);

    void emitLog(scaler::ymq::Logger::LoggingLevel level, const std::string& message);

    void addGauge(const char* name, const char* description, const char* unit, std::atomic<uint64_t>& value);

    void addOldestPendingGauge();
};

};  // namespace object_storage
};  // namespace scaler
