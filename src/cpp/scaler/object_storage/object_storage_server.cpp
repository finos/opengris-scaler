#include "scaler/object_storage/object_storage_server.h"

#include <capnp/message.h>
#include <capnp/serialize.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <exception>
#include <future>

#include "scaler/error/error.h"
#include "scaler/object_storage/message.h"
#include "scaler/ymq/buffered_bytes.h"

namespace scaler {
namespace object_storage {

// How often the receive loop wakes up to check for a shutdown request.
static constexpr std::chrono::milliseconds shutdownPollInterval {100};

// Global atomic flag to indicate termination request
static std::atomic<bool> sigRequestStop {false};

// Signal handler for SIGTERM
extern "C" void handleSigTerm([[maybe_unused]] int signum)
{
    sigRequestStop = true;
}

// Function to install the signal handler
void setupSignalHandling()
{
    std::signal(SIGTERM, handleSigTerm);
}

ObjectStorageServer::ObjectStorageServer()
{
    setupSignalHandling();
}

void ObjectStorageServer::run(
    std::string address,
    ObjectStorageServer::Identity identity,
    std::string log_level,
    std::string log_format,
    std::vector<std::string> log_paths,
    std::function<bool()> running,
    std::optional<scaler::ymq::TLSConfig> tlsConfig,
    std::function<void(const scaler::ymq::Address&)> onReady,
    std::optional<TelemetryConfig> telemetryConfig)
{
    const auto logLevel = scaler::ymq::Logger::stringToLogLevel(log_level);
    _logger             = scaler::ymq::Logger(log_format, std::move(log_paths), logLevel);
    _telemetry          = std::make_unique<ObjectStorageTelemetry>(std::move(telemetryConfig), logLevel);
    if (_telemetry->isRecording()) {
        log(scaler::ymq::Logger::LoggingLevel::info, "ObjectStorageServer: exporting telemetry over OTLP/HTTP");
    }

    try {
        _socket = std::make_unique<scaler::ymq::future::BinderSocket>(_ioContext, std::move(identity));
        const std::string networkAddress {std::move(address)};

        std::expected<scaler::ymq::Address, scaler::ymq::Error> bindResult =
            _socket->bindTo(networkAddress, std::move(tlsConfig)).get();
        if (!bindResult) {
            throw bindResult.error();
        }

        log(scaler::ymq::Logger::LoggingLevel::info,
            "ObjectStorageServer: started, listening to ",
            bindResult->toString().value_or("<unprintable address>"));

        onReady(bindResult.value());

        processRequests(running);
    } catch (const std::exception& e) {
        log(scaler::ymq::Logger::LoggingLevel::error,
            "ObjectStorageServer: unexpected server error, reason: ",
            e.what());
    }
}

void ObjectStorageServer::shutdown()
{
    if (_socket) {
        _socket.reset();
    }
}

void ObjectStorageServer::processRequests(std::function<bool()> running)
{
    Identity lastMessageIdentity;
    std::map<Identity, FullRequest> identityToFullRequest;
    while (true) {
        // what the loop logs before dispatching a request belongs to no request
        _telemetry->setCurrentRequest(RequestTiming {});
        try {
            auto invalids = std::ranges::remove_if(_pendingSendMessageFuts, [](const auto& x) { return !x.valid(); });
            _pendingSendMessageFuts.erase(invalids.begin(), invalids.end());

            for (auto& fut: _pendingSendMessageFuts) {
                if (fut.wait_for(std::chrono::seconds(0)) == std::future_status::ready) {
                    auto result = fut.get();
                    if (!result.has_value() &&
                        result.error()._errorCode != scaler::ymq::Error::ErrorCode::SocketStopRequested) {
                        log(scaler::ymq::Logger::LoggingLevel::error,
                            "ObjectStorageServer: send message failed: ",
                            result.error().what());
                    }
                }
            }

            auto maybeMessageFuture = _socket->recvMessage();
            while (maybeMessageFuture.wait_for(shutdownPollInterval) == std::future_status::timeout) {
                if (!running() || sigRequestStop) {
                    log(scaler::ymq::Logger::LoggingLevel::info, "ObjectStorageServer: stopped by user");
                    clearPendingRequests();
                    return;
                }
            }
            auto maybeMessage = maybeMessageFuture.get();

            if (!maybeMessage) {
                auto error = maybeMessage.error();
                if (error._errorCode == ymq::Error::ErrorCode::SocketStopRequested) {
                    auto n = std::ranges::count_if(_pendingSendMessageFuts, [](auto& x) {
                        return x.valid() && x.wait_for(std::chrono::seconds(0)) == std::future_status::timeout;
                    });
                    if (!n) {
                        log(scaler::ymq::Logger::LoggingLevel::info,
                            "ObjectStorageServer: stopped, number of messages leftover in the system = ",
                            std::ranges::count_if(_pendingSendMessageFuts, [](auto& x) {
                                return x.valid() && x.wait_for(std::chrono::seconds(0)) == std::future_status::timeout;
                            }));
                    }

                    if (pendingRequests.size()) {
                        log(scaler::ymq::Logger::LoggingLevel::info,
                            "ObjectStorageServer: stopped, number of pending requests leftover in the system = ",
                            pendingRequests.size());
                        clearPendingRequests();
                    }
                    return;
                } else {
                    throw error;
                }
            }

            const auto identity  = maybeMessage->address->asString().value();
            lastMessageIdentity  = identity;
            auto headerOrPayload = std::move(maybeMessage->payload);

            auto it = identityToFullRequest.find(identity);

            // A pending request's payload always arrives as one message of exactly the announced length. A
            // client that reconnects after a request was only partially delivered breaks that: its next
            // message is a new header, and the payload it was waiting for can never arrive. Drop the stale
            // request instead of completing it with the bytes of the next one, which would store the header
            // as the object's content.
            if (it != identityToFullRequest.end() && it->second.header.payloadLength != headerOrPayload->size()) {
                log(scaler::ymq::Logger::LoggingLevel::error,
                    "ObjectStorageServer: dropping a partially delivered request, expected a payload of ",
                    it->second.header.payloadLength,
                    " bytes, got a message of ",
                    headerOrPayload->size(),
                    " bytes");

                identityToFullRequest.erase(it);
                it = identityToFullRequest.end();
            }

            if (it == identityToFullRequest.end()) {
                auto& fullRequest       = identityToFullRequest[identity];
                fullRequest.header      = ObjectRequestHeader::fromBuffer(*headerOrPayload);
                fullRequest.timing      = RequestTiming::now();
                const auto& requestType = fullRequest.header.requestType;
                if (requestType == ObjectRequestType::DUPLICATE_OBJECT_I_D ||
                    requestType == ObjectRequestType::SET_OBJECT) {
                    continue;
                }
            } else {
                it->second.payload = std::move(headerOrPayload);
            }

            // NOTE: PostCondition of the previous statement: We have a full request here

            auto request = std::move(identityToFullRequest[identity]);
            identityToFullRequest.erase(identity);
            auto client = std::make_shared<Client>(identity);
            _telemetry->startRequest(request.header, request.timing);
            _telemetry->setCurrentRequest(request.timing);

            switch (request.header.requestType) {
                case ObjectRequestType::SET_OBJECT: {
                    processSetRequest(std::move(client), std::move(request));
                    break;
                }
                case ObjectRequestType::GET_OBJECT: {
                    processGetRequest(std::move(client), std::move(request));
                    break;
                }
                case ObjectRequestType::DELETE_OBJECT: {
                    processDeleteRequest(std::move(client), std::move(request));
                    break;
                }
                case ObjectRequestType::DUPLICATE_OBJECT_I_D: {
                    processDuplicateRequest(std::move(client), std::move(request));
                    break;
                }
                case ObjectRequestType::INFO_GET_TOTAL: {
                    processInfoGetTotalRequest(std::move(client), std::move(request));
                    break;
                }
                case ObjectRequestType::TELEMETRY_GET: {
                    processTelemetryGetRequest(std::move(client), std::move(request));
                    break;
                }
            }
            updateTelemetryTotals();
        } catch (const kj::Exception& e) {
            _socket->closeConnection(std::move(lastMessageIdentity));
            log(scaler::ymq::Logger::LoggingLevel::error,
                "ObjectStorageServer: Malformed capnp message. Connection closed, details: ",
                e.getDescription().cStr());
        } catch (const std::exception& e) {
            log(scaler::ymq::Logger::LoggingLevel::error, "ObjectStorageServer: unexpected error, reason: ", e.what());
        }
    }
}

void ObjectStorageServer::processSetRequest(std::shared_ptr<Client> client, FullRequest request)
{
    const auto requestHeader = std::move(request.header);
    auto requestPayload      = std::move(request.payload);
    if (requestHeader.payloadLength > memoryLimitInBytes) {
        throw std::runtime_error(
            "payload length is larger than memoryLimitInBytes=" + std::to_string(memoryLimitInBytes));
    }

    if (requestHeader.payloadLength > std::numeric_limits<size_t>::max()) {
        throw std::runtime_error("payload length is larger than SIZE_MAX=" + std::to_string(SIZE_MAX));
    }

    auto objectPtr = objectManager.setObject(requestHeader.objectID, std::move(requestPayload));

    optionallySendPendingRequests(requestHeader.objectID, objectPtr);

    ObjectResponseHeader responseHeader {
        .objectID      = requestHeader.objectID,
        .payloadLength = 0,
        .responseID    = requestHeader.requestID,
        .responseType  = ObjectResponseType::SET_O_K,
    };

    writeMessage(client, responseHeader, {});
    _telemetry->endRequest(requestHeader, request.timing, requestHeader.payloadLength);
}

void ObjectStorageServer::processGetRequest(std::shared_ptr<Client> client, FullRequest request)
{
    const auto& requestHeader = request.header;
    auto objectPtr            = objectManager.getObject(requestHeader.objectID);

    if (objectPtr != nullptr) {
        sendGetResponse(client, requestHeader, objectPtr, request.timing);
        return;
    }

    // We don't have the object yet. Send the response later after once we receive the SET request.
    addPendingRequest(requestHeader.objectID, client, requestHeader, std::move(request.timing));
}

void ObjectStorageServer::processDeleteRequest(std::shared_ptr<Client> client, FullRequest request)
{
    const auto& requestHeader = request.header;
    bool success              = objectManager.deleteObject(requestHeader.objectID);

    ObjectResponseHeader responseHeader {
        .objectID      = requestHeader.objectID,
        .payloadLength = 0,
        .responseID    = requestHeader.requestID,
        .responseType  = success ? ObjectResponseType::DEL_O_K : ObjectResponseType::DEL_NOT_EXISTS,
    };

    writeMessage(client, responseHeader, {});
    _telemetry->endRequest(requestHeader, request.timing, 0);
}

void ObjectStorageServer::processDuplicateRequest(std::shared_ptr<Client> client, FullRequest request)
{
    auto requestHeader = std::move(request.header);
    auto payload       = std::move(request.payload);
    if (requestHeader.payloadLength != ObjectID::bufferSize()) {
        throw std::runtime_error(
            "payload length should be size_of(ObjectID)=" + std::to_string(ObjectID::bufferSize()));
    }

    const ObjectID originalObjectID = ObjectID::fromBuffer(*payload);

    auto objectPtr = objectManager.duplicateObject(originalObjectID, requestHeader.objectID);

    if (objectPtr != nullptr) {
        optionallySendPendingRequests(requestHeader.objectID, objectPtr);
        sendDuplicateResponse(client, requestHeader, request.timing);
    } else {
        // We don't have the referenced original object yet. Send the response later once we receive the SET
        addPendingRequest(originalObjectID, client, requestHeader, std::move(request.timing));
    }
}

void ObjectStorageServer::processInfoGetTotalRequest(std::shared_ptr<Client> client, FullRequest request)
{
    const auto& requestHeader    = request.header;
    const uint64_t numOfFields   = 6;
    const uint64_t payloadLength = numOfFields * sizeof(uint64_t);
    // Guaranteed to be aligned with 8, but to be sure we have alignas(8)
    alignas(sizeof(uint64_t)) unsigned char serializedPayload[payloadLength];

    const uint64_t numIDs    = objectManager.size();
    const uint64_t numObjs   = objectManager.sizeUnique();
    const uint64_t totalSize = objectManager.totalObjectsSize();

    const uint64_t numPending           = _pendingRequestCount;
    const uint64_t numPendingIDs        = pendingRequests.size();
    const auto now                      = std::chrono::steady_clock::now();
    const auto oldestPending            = _pendingObjectsByAge.empty() ? now : _pendingObjectsByAge.begin()->first;
    const uint64_t oldestPendingSeconds = std::chrono::duration_cast<std::chrono::seconds>(now - oldestPending).count();

    std::memcpy(&serializedPayload[0 * sizeof(uint64_t)], &numIDs, sizeof(uint64_t));
    std::memcpy(&serializedPayload[1 * sizeof(uint64_t)], &numObjs, sizeof(uint64_t));
    std::memcpy(&serializedPayload[2 * sizeof(uint64_t)], &totalSize, sizeof(uint64_t));
    std::memcpy(&serializedPayload[3 * sizeof(uint64_t)], &numPending, sizeof(uint64_t));
    std::memcpy(&serializedPayload[4 * sizeof(uint64_t)], &numPendingIDs, sizeof(uint64_t));
    std::memcpy(&serializedPayload[5 * sizeof(uint64_t)], &oldestPendingSeconds, sizeof(uint64_t));

    ObjectResponseHeader responseHeader {
        .objectID      = requestHeader.objectID,
        .payloadLength = payloadLength,
        .responseID    = requestHeader.requestID,
        .responseType  = ObjectResponseType::INFO_GET_TOTAL_O_K,
    };
    writeMessage(client, responseHeader, {serializedPayload, payloadLength});
    _telemetry->endRequest(requestHeader, request.timing, 0);
}

void ObjectStorageServer::processTelemetryGetRequest(std::shared_ptr<Client> client, FullRequest request)
{
    const bool wasRecording = _telemetry->isRecording();
    auto taken              = _telemetry->takeRelayed();
    if (!wasRecording && _telemetry->isRecording()) {
        log(scaler::ymq::Logger::LoggingLevel::info, "ObjectStorageServer: relaying telemetry through the scheduler");
    }
    if (taken.dropped > 0) {
        log(scaler::ymq::Logger::LoggingLevel::warning,
            "ObjectStorageServer: the telemetry relay buffer was full, dropped ",
            taken.dropped,
            " batch(es)");
    }

    capnp::MallocMessageBuilder builder;
    auto batchList = builder.initRoot<scaler::protocol::TelemetryBatchList>();
    batchList.setRelays(_telemetry->relays());
    auto batches = batchList.initBatches(taken.batches.size());
    for (size_t batch_i = 0; batch_i < taken.batches.size(); ++batch_i) {
        const auto& batch = taken.batches[batch_i];
        batches[batch_i].setSignal(batch.signal);
        batches[batch_i].setPayload(
            kj::arrayPtr(reinterpret_cast<const kj::byte*>(batch.payload.data()), batch.payload.size()));
    }
    auto words   = capnp::messageToFlatArray(builder);
    auto payload = words.asBytes();

    ObjectResponseHeader responseHeader {
        .objectID      = request.header.objectID,
        .payloadLength = payload.size(),
        .responseID    = request.header.requestID,
        .responseType  = ObjectResponseType::TELEMETRY_GET_O_K,
    };
    writeMessage(client, responseHeader, {payload.begin(), payload.size()});
    _telemetry->endRequest(request.header, request.timing, 0);
}

void ObjectStorageServer::updateTelemetryTotals()
{
    _telemetry->setTotals({
        .objects         = objectManager.size(),
        .uniqueObjects   = objectManager.sizeUnique(),
        .bytes           = objectManager.totalObjectsSize(),
        .pendingRequests = _pendingRequestCount,
        .pendingObjects  = pendingRequests.size(),
        .oldestPendingSince =
            _pendingObjectsByAge.empty() ? std::nullopt : std::optional {_pendingObjectsByAge.begin()->first},
    });
}

void ObjectStorageServer::sendGetResponse(
    std::shared_ptr<Client> client,
    const ObjectRequestHeader& requestHeader,
    std::shared_ptr<const ObjectPayload> objectPtr,
    RequestTiming& timing)
{
    uint64_t payloadLength = std::min(static_cast<uint64_t>(objectPtr->size()), requestHeader.payloadLength);

    ObjectResponseHeader responseHeader {
        .objectID      = requestHeader.objectID,
        .payloadLength = payloadLength,
        .responseID    = requestHeader.requestID,
        .responseType  = ObjectResponseType::GET_O_K,
    };

    writeMessage(client, responseHeader, {objectPtr->data(), payloadLength});
    _telemetry->endRequest(requestHeader, timing, payloadLength);
}

void ObjectStorageServer::sendDuplicateResponse(
    std::shared_ptr<Client> client, const ObjectRequestHeader& requestHeader, RequestTiming& timing)
{
    ObjectResponseHeader responseHeader {
        .objectID      = requestHeader.objectID,
        .payloadLength = 0,
        .responseID    = requestHeader.requestID,
        .responseType  = ObjectResponseType::DUPLICATE_O_K,
    };

    writeMessage(client, responseHeader, {});
    _telemetry->endRequest(requestHeader, timing, 0);
}

void ObjectStorageServer::addPendingRequest(
    const ObjectID& objectID,
    std::shared_ptr<Client> client,
    const ObjectRequestHeader& requestHeader,
    RequestTiming timing)
{
    auto& requests = pendingRequests[objectID];
    requests.emplace_back(client, requestHeader, std::move(timing));
    ++_pendingRequestCount;
    if (requests.size() == 1) {
        _pendingObjectsByAge.emplace(requests.front().waitingSince, objectID);
    }
}

std::vector<ObjectStorageServer::PendingRequest> ObjectStorageServer::removePendingRequests(const ObjectID& objectID)
{
    auto it = pendingRequests.find(objectID);
    if (it == pendingRequests.end()) {
        return {};
    }

    auto requests = std::move(it->second);
    pendingRequests.erase(it);
    _pendingRequestCount -= requests.size();
    _pendingObjectsByAge.erase({requests.front().waitingSince, objectID});
    return requests;
}

void ObjectStorageServer::clearPendingRequests()
{
    pendingRequests.clear();
    _pendingRequestCount = 0;
    _pendingObjectsByAge.clear();
}

void ObjectStorageServer::optionallySendPendingRequests(
    const ObjectID& objectID, std::shared_ptr<const ObjectPayload> objectPtr)
{
    // Immediately remove the object's pending requests, or else another coroutine might process them too.
    auto requests = removePendingRequests(objectID);

    for (auto& request: requests) {
        if (request.requestHeader.requestType == ObjectRequestType::GET_OBJECT) {
            sendGetResponse(request.client, request.requestHeader, objectPtr, request.timing);
        } else {
            assert(request.requestHeader.requestType == ObjectRequestType::DUPLICATE_OBJECT_I_D);
            objectManager.duplicateObject(objectID, request.requestHeader.objectID);
            sendDuplicateResponse(request.client, request.requestHeader, request.timing);

            // Some other pending requests might be themselves dependent on this duplicated object.
            optionallySendPendingRequests(request.requestHeader.objectID, objectPtr);
        }
    }
}

};  // namespace object_storage
};  // namespace scaler
