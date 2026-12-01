#pragma once

#include <chrono>
#include <expected>
#include <future>
#include <iostream>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <utility>

#include "scaler/logging/logging.h"
#include "scaler/object_storage/constants.h"
#include "scaler/object_storage/defs.h"
#include "scaler/object_storage/message.h"
#include "scaler/object_storage/object_manager.h"
#include "scaler/object_storage/telemetry.h"
#include "scaler/ymq/address.h"
#include "scaler/ymq/buffered_bytes.h"
#include "scaler/ymq/future/binder_socket.h"
#include "scaler/ymq/io_context.h"
#include "scaler/ymq/tls_config.h"
#include "scaler/ymq/typedefs.h"

namespace scaler {
namespace object_storage {

class ObjectStorageServer {
public:
    using Identity          = scaler::ymq::Identity;
    using SendMessageFuture = std::future<std::expected<void, ymq::Error>>;

    ObjectStorageServer();

    void run(
        std::string address,
        Identity identity                               = "ObjectStorageServer",
        std::string log_level                           = "INFO",
        std::string log_format                          = "%(levelname)s: %(message)s",
        std::vector<std::string> log_paths              = {"/dev/stdout"},
        std::function<bool()> running                   = []() { return true; },
        std::optional<scaler::ymq::TLSConfig> tlsConfig = std::nullopt,
        // called on this thread with the bound address, which differs from `address` where that names port 0
        std::function<void(const scaler::ymq::Address&)> onReady = [](const scaler::ymq::Address&) {},
        // none exports nothing
        std::optional<TelemetryConfig> telemetryConfig = std::nullopt);

    void shutdown();

private:
    struct Client {
        Identity _identity;
    };

    struct PendingRequest {
        std::shared_ptr<Client> client;
        ObjectRequestHeader requestHeader;
        RequestTiming timing;
        // getObject blocks until the object is created, so the oldest of these is how long one has waited.
        std::chrono::steady_clock::time_point waitingSince {std::chrono::steady_clock::now()};
    };

    using ObjectRequestType  = scaler::protocol::ObjectRequestHeader::ObjectRequestType;
    using ObjectResponseType = scaler::protocol::ObjectResponseHeader::ObjectResponseType;

    scaler::ymq::IOContext _ioContext;
    std::unique_ptr<scaler::ymq::future::BinderSocket> _socket;

    ObjectManager objectManager;

    // Some GET and DUPLICATE requests might be delayed if the referenced object isn't available yet.
    std::map<ObjectID, std::vector<PendingRequest>> pendingRequests;
    // Kept with pendingRequests, so an info request reads its totals without walking every request.
    uint64_t _pendingRequestCount {0};
    // The objects pendingRequests waits for, by when the first request for each arrived: the oldest is first.
    std::set<std::pair<std::chrono::steady_clock::time_point, ObjectID>> _pendingObjectsByAge;

    scaler::ymq::Logger _logger;
    std::unique_ptr<ObjectStorageTelemetry> _telemetry;

    std::vector<SendMessageFuture> _pendingSendMessageFuts;

    void processRequests(std::function<bool()> stopCondition);

    // A request as it arrives: its header, then for a set or duplicate its payload.
    struct FullRequest {
        ObjectRequestHeader header;
        std::unique_ptr<scaler::ymq::Bytes> payload;
        RequestTiming timing;
    };

    void processSetRequest(std::shared_ptr<Client> client, FullRequest request);

    void processGetRequest(std::shared_ptr<Client> client, FullRequest request);

    void processDeleteRequest(std::shared_ptr<Client> client, FullRequest request);

    void processDuplicateRequest(std::shared_ptr<Client> client, FullRequest request);

    void processInfoGetTotalRequest(std::shared_ptr<Client> client, FullRequest request);

    void processTelemetryGetRequest(std::shared_ptr<Client> client, FullRequest request);

    void addPendingRequest(
        const ObjectID& objectID,
        std::shared_ptr<Client> client,
        const ObjectRequestHeader& requestHeader,
        RequestTiming timing);

    // Writes everything a request leaves the telemetry: its totals for the gauges.
    void updateTelemetryTotals();

    template <typename... Args>
    void log(scaler::ymq::Logger::LoggingLevel level, Args&&... args)
    {
        _logger.log(level, args...);
        if (_telemetry) {
            _telemetry->log(level, std::forward<Args>(args)...);
        }
    }

    // Returns the object's pending requests, empty if it has none, and forgets them.
    std::vector<PendingRequest> removePendingRequests(const ObjectID& objectID);

    void clearPendingRequests();

    template <ObjectStorageMessage T>
    void writeMessage(std::shared_ptr<Client> client, T& message, std::span<const unsigned char> payload)
    {
        // Send OSS header
        auto messageBuffer = message.toBuffer();
        auto headerPayload = std::make_unique<scaler::ymq::BufferedBytes>(
            reinterpret_cast<const char*>(messageBuffer.asBytes().begin()), messageBuffer.asBytes().size());
        auto sendHeaderFuture = _socket->sendMessage(client->_identity, std::move(headerPayload));

        _pendingSendMessageFuts.emplace_back(std::move(sendHeaderFuture));

        if (payload.empty()) {
            return;
        }

        auto payloadBytes =
            std::make_unique<scaler::ymq::BufferedBytes>(reinterpret_cast<const char*>(payload.data()), payload.size());
        auto sendPayloadFuture = _socket->sendMessage(client->_identity, std::move(payloadBytes));

        _pendingSendMessageFuts.emplace_back(std::move(sendPayloadFuture));
    }

    void sendGetResponse(
        std::shared_ptr<Client> client,
        const ObjectRequestHeader& requestHeader,
        std::shared_ptr<const ObjectPayload> objectPtr,
        RequestTiming& timing);

    void sendDuplicateResponse(
        std::shared_ptr<Client> client, const ObjectRequestHeader& requestHeader, RequestTiming& timing);

    void optionallySendPendingRequests(const ObjectID& objectID, std::shared_ptr<const ObjectPayload> objectPtr);
};

};  // namespace object_storage
};  // namespace scaler
