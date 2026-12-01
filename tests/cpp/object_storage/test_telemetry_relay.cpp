#include <gtest/gtest.h>

#include <string>

#include "scaler/object_storage/constants.h"
#include "scaler/object_storage/message.h"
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
