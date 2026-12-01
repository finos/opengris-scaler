#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "opentelemetry/sdk/logs/exporter.h"
#include "opentelemetry/sdk/metrics/push_metric_exporter.h"
#include "opentelemetry/sdk/trace/exporter.h"
#include "protocol/message.capnp.h"

namespace scaler {
namespace object_storage {

// One OTLP export request, protobuf-encoded, as the scheduler forwards it.
struct RelayedBatch {
    scaler::protocol::TelemetryBatch::Signal signal;
    std::string payload;
};

// The export requests a server without an endpoint of its own holds until the scheduler takes them; full, it drops new
// ones, like the Python processes' relay buffer.
class RelayBuffer {
public:
    struct Taken {
        std::vector<RelayedBatch> batches;
        uint64_t dropped;  // since the previous take
    };

    void push(scaler::protocol::TelemetryBatch::Signal signal, std::string payload);

    Taken take();

private:
    std::mutex _mutex;
    std::vector<RelayedBatch> _batches;
    uint64_t _dropped {0};
};

// The exporters encode each export as an OTLP request into the relay buffer, from the SDK's export threads.
class RelaySpanExporter: public opentelemetry::sdk::trace::SpanExporter {
public:
    explicit RelaySpanExporter(std::shared_ptr<RelayBuffer> buffer);

    std::unique_ptr<opentelemetry::sdk::trace::Recordable> MakeRecordable() noexcept override;

    opentelemetry::sdk::common::ExportResult Export(
        const opentelemetry::nostd::span<std::unique_ptr<opentelemetry::sdk::trace::Recordable>>& spans) noexcept
        override;

    bool ForceFlush(std::chrono::microseconds timeout) noexcept override;

    bool Shutdown(std::chrono::microseconds timeout) noexcept override;

private:
    std::shared_ptr<RelayBuffer> _buffer;
};

class RelayMetricExporter: public opentelemetry::sdk::metrics::PushMetricExporter {
public:
    explicit RelayMetricExporter(std::shared_ptr<RelayBuffer> buffer);

    opentelemetry::sdk::common::ExportResult Export(
        const opentelemetry::sdk::metrics::ResourceMetrics& data) noexcept override;

    opentelemetry::sdk::metrics::AggregationTemporality GetAggregationTemporality(
        opentelemetry::sdk::metrics::InstrumentType instrumentType) const noexcept override;

    bool ForceFlush(std::chrono::microseconds timeout) noexcept override;

    bool Shutdown(std::chrono::microseconds timeout) noexcept override;

private:
    std::shared_ptr<RelayBuffer> _buffer;
};

class RelayLogExporter: public opentelemetry::sdk::logs::LogRecordExporter {
public:
    explicit RelayLogExporter(std::shared_ptr<RelayBuffer> buffer);

    std::unique_ptr<opentelemetry::sdk::logs::Recordable> MakeRecordable() noexcept override;

    opentelemetry::sdk::common::ExportResult Export(
        const opentelemetry::nostd::span<std::unique_ptr<opentelemetry::sdk::logs::Recordable>>& records) noexcept
        override;

    bool ForceFlush(std::chrono::microseconds timeout) noexcept override;

    bool Shutdown(std::chrono::microseconds timeout) noexcept override;

private:
    std::shared_ptr<RelayBuffer> _buffer;
};

};  // namespace object_storage
};  // namespace scaler
