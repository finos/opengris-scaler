#pragma once

#include <capnp/serialize.h>

#include <array>
#include <cstdio>
#include <string>
#include <vector>

#include "protocol/object_storage.capnp.h"

namespace scaler {
namespace object_storage {

static constexpr size_t capnpHeaderSize   = 80;
static constexpr size_t capnpObjectIDSize = 48;
static constexpr size_t capnpWordSize     = sizeof(capnp::word);

template <typename T>
concept ObjectStorageMessage = requires(const T obj, std::vector<capnp::word> buffer) {
    { obj.toBuffer() } -> std::same_as<kj::Array<const capnp::word>>;

    { T::fromBuffer(buffer) } -> std::same_as<T>;
};

struct ObjectID {
    std::array<uint64_t, 4> value;

    constexpr ObjectID() {};

    constexpr ObjectID(uint64_t v0, uint64_t v1, uint64_t v2, uint64_t v3): value({v0, v1, v2, v3}) {};

    constexpr uint64_t& operator[](size_t index)
    {
        return value[index];
    }

    constexpr const uint64_t& operator[](size_t index) const
    {
        return value[index];
    }

    constexpr std::strong_ordering operator<=>(const ObjectID& other) const = default;

    static constexpr size_t bufferSize()
    {
        return capnpObjectIDSize;
    }

    kj::Array<const capnp::word> toBuffer() const;

    template <typename Buffer>
    static ObjectID fromBuffer(const Buffer& buffer)
    {
        capnp::FlatArrayMessageReader reader(
            kj::ArrayPtr<const capnp::word>((const capnp::word*)buffer.data(), bufferSize() / capnpWordSize));

        auto objectIDRoot = reader.getRoot<scaler::protocol::ObjectID>();

        return {objectIDRoot.getField0(), objectIDRoot.getField1(), objectIDRoot.getField2(), objectIDRoot.getField3()};
    }
};

static_assert(ObjectStorageMessage<ObjectID>);

// The W3C headers of the requester's span, all empty when the request is not traced.
struct OtelTraceContext {
    std::string traceparent;
    std::string tracestate;
    std::string baggage;
};

struct ObjectRequestHeader {
    ObjectID objectID;
    uint64_t payloadLength;
    uint64_t requestID;
    scaler::protocol::ObjectRequestHeader::ObjectRequestType requestType;
    OtelTraceContext traceContext {};

    kj::Array<const capnp::word> toBuffer() const;

    // The header's length varies with its trace context, so it is read from the whole buffer.
    template <typename Buffer>
    static ObjectRequestHeader fromBuffer(const Buffer& buffer)
    {
        capnp::FlatArrayMessageReader reader(
            kj::ArrayPtr<const capnp::word>((const capnp::word*)buffer.data(), buffer.size() / capnpWordSize));

        auto requestRoot  = reader.getRoot<scaler::protocol::ObjectRequestHeader>();
        auto objectIDRoot = requestRoot.getObjectID();
        auto traceRoot    = requestRoot.getTraceContext();

        return ObjectRequestHeader {
            .objectID =
                {
                    objectIDRoot.getField0(),
                    objectIDRoot.getField1(),
                    objectIDRoot.getField2(),
                    objectIDRoot.getField3(),
                },
            .payloadLength = requestRoot.getPayloadLength(),
            .requestID     = requestRoot.getRequestID(),
            .requestType   = requestRoot.getRequestType(),
            .traceContext =
                {
                    .traceparent = traceRoot.getTraceparent(),
                    .tracestate  = traceRoot.getTracestate(),
                    .baggage     = traceRoot.getBaggage(),
                },
        };
    }
};

static_assert(ObjectStorageMessage<ObjectRequestHeader>);

struct ObjectResponseHeader {
    ObjectID objectID;
    uint64_t payloadLength;
    uint64_t responseID;
    scaler::protocol::ObjectResponseHeader::ObjectResponseType responseType;

    static constexpr size_t bufferSize()
    {
        return capnpHeaderSize;
    }

    kj::Array<const capnp::word> toBuffer() const;

    template <typename Buffer>
    static ObjectResponseHeader fromBuffer(const Buffer& buffer)
    {
        capnp::FlatArrayMessageReader reader(
            kj::ArrayPtr<const capnp::word>((const capnp::word*)buffer.data(), bufferSize() / capnpWordSize));

        auto responseRoot = reader.getRoot<scaler::protocol::ObjectResponseHeader>();
        auto objectIDRoot = responseRoot.getObjectID();

        return ObjectResponseHeader {
            .objectID =
                {
                    objectIDRoot.getField0(),
                    objectIDRoot.getField1(),
                    objectIDRoot.getField2(),
                    objectIDRoot.getField3(),
                },
            .payloadLength = responseRoot.getPayloadLength(),
            .responseID    = responseRoot.getResponseID(),
            .responseType  = responseRoot.getResponseType(),
        };
    }
};

static_assert(ObjectStorageMessage<ObjectResponseHeader>);

};  // namespace object_storage
};  // namespace scaler
