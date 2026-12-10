#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "opentelemetry/proto/collector/logs/v1/logs_service.pb.h"
#include "scaler/object_storage/constants.h"
#include "scaler/object_storage/message.h"
#include "scaler/object_storage/telemetry.h"
#include "scaler/object_storage/telemetry_relay.h"

using scaler::object_storage::ObjectRequestHeader;
using scaler::object_storage::RelayBuffer;
using Signal      = scaler::protocol::TelemetryBatch::Signal;
using RequestType = scaler::protocol::ObjectRequestHeader::ObjectRequestType;

TEST(TelemetryRelayTest, AFullBufferDropsNewBatchesAndCountsThem)
{
    RelayBuffer buffer;
    for (size_t batch_i = 0; batch_i < scaler::object_storage::relayBufferCapacity + 2; ++batch_i) {
        buffer.push(Signal::TRACES, std::to_string(batch_i));
    }

    auto taken = buffer.take();
    EXPECT_EQ(taken.batches.size(), scaler::object_storage::relayBufferCapacity);
    EXPECT_EQ(taken.batches.front().payload, "0");
    EXPECT_EQ(taken.dropped, 2);

    auto empty = buffer.take();
    EXPECT_TRUE(empty.batches.empty());
    EXPECT_EQ(empty.dropped, 0);
}

TEST(TelemetryRelayTest, ARequestHeaderCarriesItsTraceContextAtAnyLength)
{
    ObjectRequestHeader header {
        .objectID      = {0, 1, 2, 3},
        .payloadLength = 5,
        .requestID     = 42,
        .requestType   = RequestType::GET_OBJECT,
        .traceContext =
            {
                .traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
                .tracestate  = "",
                .baggage     = "scaler.client.id=Client%7Cabc," + std::string(500, 'x') + "=1",
            },
    };

    auto buffer = header.toBuffer();
    auto bytes  = buffer.asBytes();
    auto read   = ObjectRequestHeader::fromBuffer(std::string(bytes.begin(), bytes.end()));

    EXPECT_EQ(read.objectID, header.objectID);
    EXPECT_EQ(read.requestID, 42);
    EXPECT_EQ(read.requestType, RequestType::GET_OBJECT);
    EXPECT_EQ(read.traceContext.traceparent, header.traceContext.traceparent);
    EXPECT_EQ(read.traceContext.baggage, header.traceContext.baggage);
}

TEST(TelemetryRelayTest, ARecordLoggedWhileAnsweringATracedRequestCarriesItsSpan)
{
    scaler::object_storage::ObjectStorageTelemetry telemetry {
        scaler::object_storage::TelemetryConfig {.resourceAttributes = {}, .exportsDirectly = false},
        scaler::ymq::Logger::LoggingLevel::info};
    telemetry.takeRelayed();  // the scheduler's first pull starts recording

    ObjectRequestHeader header {
        .objectID      = {0, 1, 2, 3},
        .payloadLength = 0,
        .requestID     = 1,
        .requestType   = RequestType::GET_OBJECT,
        .traceContext  = {.traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"},
    };
    auto timing = scaler::object_storage::RequestTiming::now();
    telemetry.startRequest(header, timing);
    telemetry.setCurrentRequest(timing);
    telemetry.log(scaler::ymq::Logger::LoggingLevel::error, "inside the request");
    telemetry.setCurrentRequest({});
    telemetry.log(scaler::ymq::Logger::LoggingLevel::error, "after the request");
    telemetry.endRequest(header, timing, 0);
    telemetry.flush();

    std::vector<opentelemetry::proto::logs::v1::LogRecord> records;
    for (const auto& batch: telemetry.takeRelayed().batches) {
        if (batch.signal != Signal::LOGS) {
            continue;
        }
        opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest request;
        ASSERT_TRUE(request.ParseFromString(batch.payload));
        for (const auto& resourceLogs: request.resource_logs()) {
            for (const auto& scopeLogs: resourceLogs.scope_logs()) {
                records.insert(records.end(), scopeLogs.log_records().begin(), scopeLogs.log_records().end());
            }
        }
    }

    ASSERT_EQ(records.size(), 2);
    const std::string traceID {"\x01\x23\x45\x67\x89\xab\xcd\xef\x01\x23\x45\x67\x89\xab\xcd\xef", 16};
    EXPECT_EQ(records[0].body().string_value(), "inside the request");
    EXPECT_EQ(records[0].trace_id(), traceID);
    EXPECT_EQ(records[1].trace_id(), "");
}
